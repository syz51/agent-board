//! The git worktree a worker or judge runs in, so it never works in the project root that
//! other threads share.
//!
//! Includes both:
//! - Branch/ref resolution (`worker_worktree`, `review_worktree`) preserving `origin/HEAD` ->
//!   `origin/main` -> `origin/master` -> `main` -> `master` resolution, 60s network fetches,
//!   PR/task-branch fetches for review judges, and `-YYYYMMDD-HHMMSS` collision suffixes;
//! - Daemon-owned git worktree lifecycle ([`WorktreeManager`], [`WorktreeStore`],
//!   [`WorktreeRecord`], [`WorktreeHandle`]) that creates isolated worktrees under
//!   `$BOARD_HOME/worktrees/<repo-slug>/<run-or-task-id>`, tracks them behind a clean
//!   persistence boundary (`daemon.db`), and safely cleans up clean ended worktrees while
//!   refusing to delete dirty worktrees silently (recording a Trail Rule entry in
//!   `$BOARD_HOME/state/worktree-events.jsonl`);
//! - Empty worker worktree and local `task/*` branch cleanup
//!   ([`WorktreeManager::cleanup_empty_worker_worktree`]) when a dispatched worker stops
//!   without completing its task (leaves the task `open` or ends without claiming it), for
//!   both daemon-managed and T3-created worktrees: once no live thread uses the worktree,
//!   `git status --porcelain` is clean, and the local branch has no commits ahead of
//!   `origin`'s default branch (or `origin` already holds its tip), the worktree is removed
//!   and the unused local `task/<id>` branch is deleted so the next worker can reuse
//!   `task/<id>` without a timestamp suffix; otherwise both are kept with a Trail Rule
//!   entry and a board note stating why.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use board_proto::{TaskId, Timestamp};
use chrono::TimeDelta;
use serde::{Deserialize, Serialize};

use crate::config::Home;
use crate::state;
use crate::t3::NewWorktree;

/// macOS TCC privacy hint appended to git failures or timeouts on protected folders.
pub const PRIVACY_HINT: &str = ": macOS may be keeping board out of this folder. Answer its \
    prompt if one is open, or turn on board under System Settings > Privacy & Security > Files \
    and Folders";

/// Typed error for a macOS TCC privacy refusal on a protected folder (`~/Documents`,
/// `~/Desktop`, `~/Downloads`, `~/Library/Mobile Documents`, `~/Library/CloudStorage`,
/// `/Volumes/...`, or a symlink into one): timeout, `Operation not permitted` (`EPERM`),
/// `Interrupted system call` (`EINTR`), or unreadable `.git`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivacyRefusal {
    pub project: PathBuf,
    pub detail: String,
}

impl std::fmt::Display for PrivacyRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for PrivacyRefusal {}

/// Returns the [`PrivacyRefusal`] cause when `err` came from a macOS TCC privacy refusal on a
/// protected folder.
pub fn privacy_refusal(err: &anyhow::Error) -> Option<&PrivacyRefusal> {
    err.chain()
        .find_map(|cause| cause.downcast_ref::<PrivacyRefusal>())
}

/// How long a git command may run, and whether a timeout may be a macOS privacy prompt.
#[derive(Clone, Copy)]
struct Wait {
    limit: Duration,
    on_folder: bool,
}

/// A git command that only reads the repository answers in about a second, unless something
/// holds it, such as a macOS privacy prompt for a protected folder, which git waits on with
/// no end. So a stuck start fails soon instead of spending the daemon's reconcile on one
/// board, with room left for a slow disk or the first run of macOS's git shim.
const LOCAL: Wait = Wait {
    limit: Duration::from_secs(20),
    on_folder: true,
};
/// A fetch, which waits on the network; the commands before it already read the folder.
const FETCH: Wait = Wait {
    limit: Duration::from_secs(60),
    on_folder: false,
};
/// Creating or removing a worktree on disk (may check out many files); the commands before it
/// already verified folder access.
const WORKTREE_OP: Wait = Wait {
    limit: Duration::from_secs(60),
    on_folder: false,
};

/// Named state file holding daemon-managed worktree records until Slice 1.3 migrates them
/// into `daemon.db`'s `worktrees` table.
pub const WORKTREES_STATE_NAME: &str = "worktrees";

/// Directory name under `$BOARD_HOME/worktrees/` holding per-task CoW-cloned `target/`
/// build caches preserved across worker -> review -> re-review worktree cleanups.
pub const BUILD_CACHE_DIR_NAME: &str = ".build-cache";

/// Reserved slot name under `$BOARD_HOME/worktrees/.build-cache/<repo>/` holding the rolling
/// per-repo baseline `target/` cache used to warm fresh worker worktrees.
pub const BUILD_CACHE_BASELINE_SLOT: &str = "_baseline";

/// Hidden staging directory under `$BOARD_HOME/worktrees/.build-cache/` holding in-progress
/// CoW clones and temporary metadata files before they are atomically swapped into a repo slot
/// under `build_cache_lock`. Leading dot guarantees it never collides with a [`safe_segment`]
/// repo slug.
const BUILD_CACHE_STAGING_DIR: &str = ".staging";

/// Default maximum age of an untouched build-cache entry before pruning.
pub const BUILD_CACHE_TTL: TimeDelta = TimeDelta::hours(4);

/// Default maximum number of per-task build-cache entries kept per repository slug.
pub const BUILD_CACHE_MAX_PER_REPO: usize = 2;

/// Effective retention bounds for `$BOARD_HOME/worktrees/.build-cache/<repo>/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildCachePolicy {
    /// Maximum number of per-task slots kept per repository slug (`0` disables per-task
    /// stashing while still allowing `_baseline`).
    pub max_per_repo: usize,
    /// Maximum age of an untouched per-task or `_baseline` slot (`<= 0` disables caching).
    pub ttl: TimeDelta,
}

impl Default for BuildCachePolicy {
    fn default() -> Self {
        Self {
            max_per_repo: BUILD_CACHE_MAX_PER_REPO,
            ttl: BUILD_CACHE_TTL,
        }
    }
}

/// Maximum time allowed for one CoW clone of a build cache `target/` directory.
const COW_CLONE_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum time allowed for pre-installing locked Bun dependencies in one package directory
/// inside a freshly created daemon worktree.
const BUN_INSTALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum time allowed for running a repository's `orca.yaml` `scripts.setup` hook inside a
/// freshly created daemon worktree.
const ORCA_SETUP_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum size in bytes accepted when reading a worktree's `orca.yaml`.
const ORCA_YAML_MAX_BYTES: u64 = 256 * 1024;

/// Maximum bytes retained from stdout/stderr of `orca.yaml` `scripts.setup` for diagnostics.
const ORCA_SETUP_OUTPUT_LIMIT: usize = 4096;

/// Maximum number of dirty `git status --porcelain` lines recorded per Trail Rule entry.
const DIRTY_ENTRIES_MAX: usize = 50;

/// Default retention window for [`WorktreeStatus::DirtySkipped`] and [`WorktreeStatus::Kept`]
/// ended worktrees before their uncommitted diff is archived to `$BOARD_HOME/state/` and the
/// worktree directory is removed (preserving local branch refs and commits).
pub const DIRTY_WORKTREE_RETENTION: TimeDelta = TimeDelta::hours(24);

/// Grace window before a [`WorktreeStatus::DirtySkipped`] or [`WorktreeStatus::Kept`] worktree
/// belonging to a closed (`done` or `dropped`) task — or a terminal `review/*` worktree — is
/// archived and removed.
pub const CLOSED_TASK_DIRTY_WORKTREE_GRACE: TimeDelta = TimeDelta::hours(1);

/// Retention window for archived dirty-worktree patch snapshots under
/// `$BOARD_HOME/state/worktree-archives/`.
pub const WORKTREE_ARCHIVE_RETENTION: TimeDelta = TimeDelta::days(14);

/// Directory name under `$BOARD_HOME/state/` storing archived dirty worktree diffs/patches
/// written before reaping dirty ended worktrees (Trail Rule).
pub const WORKTREE_ARCHIVE_DIR_NAME: &str = "worktree-archives";

/// Maximum total size of one archived dirty worktree patch file (2 MiB).
const WORKTREE_ARCHIVE_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Maximum size of a single untracked text file inlined into a dirty worktree patch archive.
const WORKTREE_ARCHIVE_UNTRACKED_FILE_MAX_BYTES: u64 = 256 * 1024;

/// Minimum interval between server task-status probes for reaping closed-task dirty worktrees.
const CLOSED_DIRTY_WORKTREE_CHECK_INTERVAL: TimeDelta = TimeDelta::seconds(60);

/// Maximum consecutive transient cleanup failures before a worktree record is parked as
/// [`WorktreeStatus::CleanupParked`] and excluded from further automatic
/// [`WorktreeManager::cleanup_ended`] retries.
pub const CLEANUP_ERROR_MAX_ATTEMPTS: u32 = 5;

/// Initial backoff after the first transient cleanup failure; doubles on each subsequent
/// failure up to [`CLEANUP_ERROR_BACKOFF_MAX`] (30s -> 60s -> 120s -> 240s, then parked on
/// attempt [`CLEANUP_ERROR_MAX_ATTEMPTS`]).
pub const CLEANUP_ERROR_BACKOFF_FIRST: TimeDelta = TimeDelta::seconds(30);

/// Maximum backoff between transient cleanup retries.
pub const CLEANUP_ERROR_BACKOFF_MAX: TimeDelta = TimeDelta::minutes(10);

fn is_zero(v: &u32) -> bool {
    *v == 0
}

static COW_STAGE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Candidate `target/` directory that may seed a review worktree's build cache via CoW clone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildCacheCandidate {
    /// Path to an existing `target` directory (never a worktree root or source directory).
    pub target_dir: PathBuf,
    /// Human-readable origin label recorded in logs and Trail Rule events.
    pub source_label: String,
    /// Recency timestamp used to prefer the newest build output (e.g. latest worker or prior
    /// review) when multiple candidates exist.
    pub updated_at: Timestamp,
}

/// Outcome of a low-level CoW directory clone ([`cow_clone_dir`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CowCloneOutcome {
    Cloned,
    SourceMissing,
    SourceEmpty,
    DestinationExists,
    SkippedInvalidSource { reason: String },
    Unsupported { reason: String },
    Failed { error: String },
}

/// Outcome of seeding a review worktree's `target/` build cache via
/// [`WorktreeManager::seed_review_target`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildCacheSeedOutcome {
    Seeded {
        source_target: PathBuf,
        source_label: String,
    },
    NotSeeded {
        reason: String,
    },
}

/// Outcome of stashing a worktree's `target/` directory into the CoW build cache via
/// [`WorktreeManager::stash_build_cache`] or [`WorktreeManager::refresh_baseline_build_cache`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildCacheStashOutcome {
    Stashed { cache_target: PathBuf },
    NoTarget,
    Skipped { reason: String },
    Unsupported { reason: String },
    Failed { error: String },
}

/// Outcome of pre-installing locked Bun dependencies for one package directory inside a
/// freshly created daemon worktree via [`WorktreeManager::seed_bun_deps`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BunDepsSeedOutcome {
    Installed { package_dir: PathBuf },
    AlreadyPresent { package_dir: PathBuf },
    SkippedNotIgnored { package_dir: PathBuf },
    SkippedNoBun { package_dir: PathBuf },
    Failed { package_dir: PathBuf, error: String },
}

/// Purpose of a daemon-managed worktree created by [`WorktreeManager::create`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorktreePurpose {
    /// Worker worktree (eligible for explicitly opted-in trusted `orca.yaml` setup).
    Worker,
    /// Review or judge worktree (never executes `orca.yaml` setup hooks).
    Review,
}

/// How an opted-in repository's worktree setup hook is sourced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrcaSetupSource {
    /// Read `orca.yaml` and resolve its referenced script strictly from the trusted main
    /// checkout (`repo_root`), never from the untrusted worktree checkout.
    TrustedMainCheckout,
    /// Execute an explicit setup command configured in local `config.toml`
    /// (`[orca_setup.scripts]`), never reading `orca.yaml` from the worktree (and still
    /// resolving any repo-relative script path strictly from `repo_root`).
    ConfiguredAllowlist(String),
}

impl OrcaSetupSource {
    fn as_event_str(&self) -> &'static str {
        match self {
            Self::TrustedMainCheckout => "trusted_main_checkout",
            Self::ConfiguredAllowlist(_) => "configured_allowlist",
        }
    }
}

/// Policy governing explicit per-repo opt-in for running `orca.yaml` `scripts.setup` hooks
/// during non-review (worker) worktree creation.
///
/// Defaults to empty (disabled for every repository). Review worktrees never execute
/// `orca.yaml` setup hooks regardless of this policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrcaSetupPolicy {
    /// Normalized repo keys (or absolute main checkout paths) explicitly opted in to reading
    /// `orca.yaml` and executing its referenced script strictly from the trusted main checkout.
    pub allowed_repos: BTreeSet<String>,
    /// Explicit per-repo trusted setup commands configured directly on this host (normalized
    /// repo key or absolute main checkout path -> command). Takes precedence over `orca.yaml`
    /// and implicitly opts the repo in.
    pub scripts: BTreeMap<String, String>,
}

impl OrcaSetupPolicy {
    fn normalize_key(raw: &str) -> Option<String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        if Path::new(trimmed).is_absolute() {
            return Some(trimmed.to_owned());
        }
        Some(board_proto::normalize_repo(trimmed).unwrap_or_else(|| trimmed.to_owned()))
    }

    /// Builder-style helper opting `repo` (repo key or absolute checkout path) in to reading
    /// `orca.yaml` strictly from its trusted main checkout.
    #[must_use]
    pub fn allow_repo(mut self, repo: impl AsRef<str>) -> Self {
        if let Some(norm) = Self::normalize_key(repo.as_ref()) {
            self.allowed_repos.insert(norm);
        }
        self
    }

    /// Builder-style helper configuring an explicit trusted setup command for `repo` (repo
    /// key or absolute checkout path), implicitly opting it in.
    #[must_use]
    pub fn with_script(mut self, repo: impl AsRef<str>, script: impl Into<String>) -> Self {
        if let Some(norm) = Self::normalize_key(repo.as_ref()) {
            let trimmed = script.into().trim().to_owned();
            if !trimmed.is_empty() {
                self.scripts.insert(norm, trimmed);
            }
        }
        self
    }

    /// Resolves whether `repo_key` / `repo_root` is explicitly opted in and from which
    /// trusted source its setup hook should be loaded.
    #[must_use]
    pub fn resolve(&self, repo_key: Option<&str>, repo_root: &Path) -> Option<OrcaSetupSource> {
        let lookup_key = repo_key.and_then(Self::normalize_key);

        if let Some(key) = &lookup_key
            && let Some(cmd) = self.scripts.get(key)
        {
            return Some(OrcaSetupSource::ConfiguredAllowlist(cmd.clone()));
        }
        if let Some(raw) = repo_key.map(str::trim).filter(|k| !k.is_empty())
            && let Some(cmd) = self.scripts.get(raw)
        {
            return Some(OrcaSetupSource::ConfiguredAllowlist(cmd.clone()));
        }
        for (entry, cmd) in &self.scripts {
            let p = Path::new(entry);
            if p.is_absolute() && same_path_paths(p, repo_root) {
                return Some(OrcaSetupSource::ConfiguredAllowlist(cmd.clone()));
            }
        }

        if let Some(key) = &lookup_key
            && self.allowed_repos.contains(key)
        {
            return Some(OrcaSetupSource::TrustedMainCheckout);
        }
        if let Some(raw) = repo_key.map(str::trim).filter(|k| !k.is_empty())
            && self.allowed_repos.contains(raw)
        {
            return Some(OrcaSetupSource::TrustedMainCheckout);
        }
        for entry in &self.allowed_repos {
            let p = Path::new(entry);
            if p.is_absolute() && same_path_paths(p, repo_root) {
                return Some(OrcaSetupSource::TrustedMainCheckout);
            }
        }
        None
    }

    /// Returns `true` when `repo_key` / `repo_root` is explicitly opted in.
    #[must_use]
    pub fn is_opted_in(&self, repo_key: Option<&str>, repo_root: &Path) -> bool {
        self.resolve(repo_key, repo_root).is_some()
    }
}

/// Outcome of running a repository's `orca.yaml` `scripts.setup` hook inside a freshly
/// created daemon worktree via [`WorktreeManager::run_orca_setup`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrcaSetupOutcome {
    /// Skipped because the repository is not explicitly opted in via `[orca_setup]` config.
    SkippedNotOptedIn,
    /// Skipped because review worktrees never execute `orca.yaml` setup hooks.
    SkippedReview,
    /// Trusted `orca.yaml` was absent or defined no non-empty `scripts.setup` hook.
    Absent,
    /// `scripts.setup` exited with status 0.
    Succeeded { script: String },
    /// Reading/parsing/validating trusted `orca.yaml` or its script failed, or `scripts.setup`
    /// failed to spawn or exited non-zero.
    Failed {
        script: Option<String>,
        error: String,
    },
    /// `scripts.setup` exceeded the bounded timeout and its process group was terminated.
    TimedOut { script: String, timeout: Duration },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BuildCacheMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_id: Option<TaskId>,
    repo_slug: String,
    source_kind: String,
    source_run_id: String,
    updated_at: Timestamp,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BuildCacheCloner {
    /// Production policy: APFS `cp -c -a` (same-device APFS only) or Linux
    /// `cp --reflink=always -a`; never falls back to a physical byte copy.
    CowOnly,
    /// Test-only fallback for non-reflink Linux CI filesystems (e.g. ext4) so daemon and
    /// `WorktreeManager` orchestration tests still verify candidate selection, stashing,
    /// source isolation, and re-review reuse everywhere.
    TestCopyIfUnsupported,
}

/// Handle to an isolated git worktree created and owned by [`WorktreeManager`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeHandle {
    /// Run or task identifier uniquely naming this managed worktree record.
    pub id: String,
    /// Normalized repository slug used as the parent folder under `$BOARD_HOME/worktrees/`.
    pub repo_slug: String,
    /// Path of the source git repository checkout (`git -C <repo_root>`).
    pub repo_root: PathBuf,
    /// Path of the isolated git worktree directory.
    pub path: PathBuf,
    /// Branch checked out in `path`.
    pub branch: String,
    /// Base ref `branch` was created from (e.g. `origin/main` or `origin/feat/x`).
    pub base: String,
}

/// Lifecycle state of a tracked daemon-owned worktree record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeStatus {
    Active,
    Released,
    /// Worktree had uncommitted or untracked changes and was intentionally left untouched.
    DirtySkipped,
    /// Worktree was intentionally left untouched (for example, unpushed commits ahead of
    /// `origin` or a live thread still using it) and excluded from automatic
    /// [`WorktreeManager::cleanup_ended`] retries.
    Kept,
    /// A transient error (such as lock contention or timeout) prevented cleanup; eligible for
    /// bounded exponential-backoff retry on later [`WorktreeManager::cleanup_ended`] passes
    /// until [`CLEANUP_ERROR_MAX_ATTEMPTS`] is reached.
    CleanupError,
    /// A permanent cleanup error (such as a broken `.git` gitfile / missing gitdir) or a
    /// transient error that exceeded [`CLEANUP_ERROR_MAX_ATTEMPTS`] parked this record;
    /// left intact on disk and excluded from further automatic
    /// [`WorktreeManager::cleanup_ended`] retries.
    CleanupParked,
    #[serde(other)]
    Unknown,
}

/// Persisted metadata for one daemon-managed git worktree (`daemon.db` `worktrees` table
/// shape for Slice 1.3 `agent-board-679`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeRecord {
    pub id: String,
    pub repo_slug: String,
    pub repo_root: PathBuf,
    pub path: PathBuf,
    pub branch: String,
    pub base: String,
    pub status: WorktreeStatus,
    pub created_at: Timestamp,
    pub last_used_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup_note: Option<String>,
    /// Number of consecutive failed cleanup attempts for this worktree.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cleanup_attempts: u32,
    /// Earliest timestamp at which [`WorktreeManager::cleanup_ended`] may retry a
    /// [`WorktreeStatus::CleanupError`] record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cleanup_retry_at: Option<Timestamp>,
    /// Last cleanup error message recorded in `worktree-events.jsonl`, used to deduplicate
    /// identical repeated error trail records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cleanup_error: Option<String>,
}

impl WorktreeRecord {
    /// Returns `true` when this ended worktree record is eligible for an automatic cleanup
    /// attempt at `now` (excluding parked `DirtySkipped` / `CleanupParked` records and
    /// transient `CleanupError` records still within their retry backoff window).
    #[must_use]
    pub fn is_cleanup_due(&self, now: Timestamp) -> bool {
        if matches!(
            self.status,
            WorktreeStatus::DirtySkipped | WorktreeStatus::Kept | WorktreeStatus::CleanupParked
        ) {
            return false;
        }
        if self.status == WorktreeStatus::CleanupError
            && self
                .next_cleanup_retry_at
                .is_some_and(|retry_at| now < retry_at)
        {
            return false;
        }
        true
    }
}

/// Result of [`WorktreeManager::prepare_review`]: a created worktree plus how its base ref
/// was chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedReviewWorktree {
    pub handle: WorktreeHandle,
    pub source: ReviewBase,
    pub fetch_error: Option<String>,
}

/// Result of [`WorktreeManager::cleanup`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CleanupOutcome {
    /// Clean worktree was removed via `git worktree remove` (preserving non-review branch
    /// refs and deleting daemon-created ephemeral `review/*` branch refs when they have no
    /// unique unpushed commits).
    Removed {
        id: String,
        path: PathBuf,
        branch: String,
    },
    /// Worktree directory was already missing on disk; git metadata pruned, any safe
    /// ephemeral `review/*` branch ref deleted, and record dropped.
    AlreadyGone {
        id: String,
        path: PathBuf,
        branch: String,
    },
    /// Worktree had uncommitted, staged, or untracked changes: left untouched on disk and
    /// recorded in `trail_path` (Trail Rule).
    SkippedDirty {
        id: String,
        path: PathBuf,
        branch: String,
        dirty_entries: Vec<String>,
        trail_path: PathBuf,
    },
    /// Checking or removing the worktree failed transiently: left untouched on disk,
    /// scheduled for bounded backoff retry, and recorded on first occurrence (or cause
    /// change) in `trail_path` (Trail Rule).
    SkippedError {
        id: String,
        path: PathBuf,
        branch: String,
        error: String,
        trail_path: PathBuf,
    },
    /// Checking or removing the worktree failed permanently (e.g. broken `.git` gitfile) or
    /// exceeded [`CLEANUP_ERROR_MAX_ATTEMPTS`]: left untouched on disk, parked as
    /// [`WorktreeStatus::CleanupParked`], and recorded in `trail_path` (Trail Rule).
    ParkedError {
        id: String,
        path: PathBuf,
        branch: String,
        error: String,
        permanent: bool,
        attempts: u32,
        trail_path: PathBuf,
    },
    /// Dirty or kept ended worktree had its uncommitted changes archived to `archive_path`
    /// (Trail Rule), was removed via `git worktree remove --force` (preserving non-review
    /// branch refs and all local commits), and was dropped from the store.
    ArchivedAndRemoved {
        id: String,
        path: PathBuf,
        branch: String,
        archive_path: PathBuf,
        dirty_count: usize,
    },
}

/// Input describing an ended worker's worktree and local branch that may be cleaned up when
/// the worker stopped without commits.
#[derive(Debug, Clone)]
pub struct EmptyWorkerCleanup<'a> {
    /// Repository root checkout (`git -C <repo_root>`).
    pub repo_root: &'a Path,
    /// Local branch created for the worker (must be a `task/*` branch).
    pub branch: &'a str,
    /// Optional base ref the branch was created from (e.g. `origin/main`).
    pub base: Option<&'a str>,
    /// Daemon-managed [`WorktreeRecord::id`], when created by [`WorktreeManager`].
    pub worktree_id: Option<&'a str>,
    /// Known worktree directory path, when already known (otherwise discovered via
    /// [`WorktreeStore`] or `git worktree list --porcelain` for `branch`).
    pub worktree_path: Option<&'a Path>,
}

/// Result of [`WorktreeManager::cleanup_empty_worker_worktree`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmptyWorkerCleanupOutcome {
    /// Clean empty worktree (if present) was removed and unused local branch deleted.
    Removed {
        branch: String,
        worktree_path: Option<PathBuf>,
        worktree_removed: bool,
        branch_deleted: bool,
    },
    /// Neither a linked worktree nor a local branch existed (nothing to clean up).
    AlreadyAbsent { branch: String },
    /// Worktree had uncommitted, staged, or untracked changes; both worktree and branch kept.
    KeptDirty {
        branch: String,
        worktree_path: PathBuf,
        dirty_count: usize,
        dirty_entries: Vec<String>,
        trail_path: PathBuf,
    },
    /// Local branch had unpushed commits ahead of `origin`; both worktree and branch kept.
    KeptUnpushed {
        branch: String,
        worktree_path: Option<PathBuf>,
        head_sha: String,
        unpushed_commits: u64,
        trail_path: PathBuf,
    },
    /// Checking or removing the worktree or deleting the branch failed; recorded in
    /// `trail_path` (Trail Rule) without stopping reconcile.
    Failed {
        branch: String,
        worktree_path: Option<PathBuf>,
        error: String,
        trail_path: PathBuf,
    },
}

/// Persistence boundary for daemon-managed [`WorktreeRecord`]s.
///
/// Backed by [`JsonWorktreeStore`] (`$BOARD_HOME/state/worktrees.json`) today and designed
/// to be backed by `daemon.db`'s `worktrees` table in Slice 1.3 (`agent-board-679`) with no
/// changes to [`WorktreeManager`] or callers.
pub trait WorktreeStore: Send + Sync {
    fn list(&self) -> Result<Vec<WorktreeRecord>>;
    fn get(&self, id: &str) -> Result<Option<WorktreeRecord>>;
    fn upsert(&self, record: WorktreeRecord) -> Result<()>;
    fn remove(&self, id: &str) -> Result<()>;
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct WorktreeFile {
    #[serde(default, deserialize_with = "lenient_worktree_map")]
    records: BTreeMap<String, WorktreeRecord>,
}

fn lenient_worktree_map<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, WorktreeRecord>, D::Error> {
    let serde_json::Value::Object(entries) = serde_json::Value::deserialize(d)? else {
        return Ok(BTreeMap::new());
    };
    Ok(entries
        .into_iter()
        .filter_map(|(key, value)| match serde_json::from_value(value) {
            Ok(record) => Some((key, record)),
            Err(err) => {
                tracing::warn!("worktree state: skipped unreadable entry {key:?}: {err}");
                None
            }
        })
        .collect())
}

/// File-backed [`WorktreeStore`] storing records atomically in `$BOARD_HOME/state/worktrees.json`.
pub struct JsonWorktreeStore {
    home: Home,
    lock: Mutex<()>,
}

impl JsonWorktreeStore {
    pub fn new(home: Home) -> Self {
        Self {
            home,
            lock: Mutex::new(()),
        }
    }

    fn load_locked(&self) -> WorktreeFile {
        state::load_named_keeping_unreadable(&self.home, WORKTREES_STATE_NAME)
    }

    fn save_locked(&self, file: &WorktreeFile) -> Result<()> {
        state::save_named(&self.home, WORKTREES_STATE_NAME, file)
    }
}

impl WorktreeStore for JsonWorktreeStore {
    fn list(&self) -> Result<Vec<WorktreeRecord>> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(self.load_locked().records.into_values().collect())
    }

    fn get(&self, id: &str) -> Result<Option<WorktreeRecord>> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(self.load_locked().records.remove(id))
    }

    fn upsert(&self, record: WorktreeRecord) -> Result<()> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut file = self.load_locked();
        file.records.insert(record.id.clone(), record);
        self.save_locked(&file)
    }

    fn remove(&self, id: &str) -> Result<()> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut file = self.load_locked();
        if file.records.remove(id).is_some() {
            self.save_locked(&file)?;
        }
        Ok(())
    }
}

/// In-memory [`WorktreeStore`] for isolated unit tests.
#[derive(Default)]
pub struct InMemoryWorktreeStore {
    records: Mutex<BTreeMap<String, WorktreeRecord>>,
}

impl WorktreeStore for InMemoryWorktreeStore {
    fn list(&self) -> Result<Vec<WorktreeRecord>> {
        let guard = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(guard.values().cloned().collect())
    }

    fn get(&self, id: &str) -> Result<Option<WorktreeRecord>> {
        let guard = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(guard.get(id).cloned())
    }

    fn upsert(&self, record: WorktreeRecord) -> Result<()> {
        let mut guard = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        guard.insert(record.id.clone(), record);
        Ok(())
    }

    fn remove(&self, id: &str) -> Result<()> {
        let mut guard = self.records.lock().unwrap_or_else(PoisonError::into_inner);
        guard.remove(id);
        Ok(())
    }
}

/// Normalizes a single directory-name segment for `$BOARD_HOME/worktrees/<repo-slug>/<id>`:
/// keeps ASCII alphanumerics, `-`, `_`, and `.`, maps everything else to `-`, trims leading
/// dots/hyphens so `.` / `..` / hidden names cannot appear, and falls back to `"unnamed"`.
pub fn safe_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut last_dash = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.') {
            out.push(ch);
            last_dash = false;
        } else if !last_dash && !out.is_empty() {
            out.push('-');
            last_dash = true;
        }
    }
    let trimmed = out.trim_matches(|c| c == '-' || c == '.');
    if trimmed.is_empty() {
        "unnamed".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Derives `<repo-slug>` from a normalized repo key (e.g. `"github.com/org/agent-board"`)
/// or, when none is configured, from `project`'s directory name.
pub fn repo_slug(repo_key: Option<&str>, project: &Path) -> String {
    if let Some(key) = repo_key.map(str::trim).filter(|k| !k.is_empty()) {
        return safe_segment(key);
    }
    let name = project
        .file_name()
        .map(|n| n.to_string_lossy())
        .unwrap_or_default();
    safe_segment(&name)
}

/// RAII guard registering in-flight staging entry names under `.build-cache/.staging/` so a
/// concurrent [`WorktreeManager::prune_build_cache`] skips active staging paths while still
/// reaping orphaned leftovers from crashed runs.
struct ActiveStagingGuard {
    active: Arc<Mutex<BTreeSet<String>>>,
    names: Vec<String>,
}

impl ActiveStagingGuard {
    fn register(
        active: &Arc<Mutex<BTreeSet<String>>>,
        names: impl IntoIterator<Item = String>,
    ) -> Self {
        let names: Vec<String> = names.into_iter().collect();
        let mut guard = active.lock().unwrap_or_else(PoisonError::into_inner);
        for name in &names {
            guard.insert(name.clone());
        }
        Self {
            active: Arc::clone(active),
            names,
        }
    }
}

impl Drop for ActiveStagingGuard {
    fn drop(&mut self) {
        let mut guard = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        for name in &self.names {
            guard.remove(name);
        }
    }
}

/// Test-only synchronization hook allowing a test to pause `clone_dir` after the staged clone
/// exists on disk so a concurrent `prune_build_cache` can be exercised deterministically.
#[cfg(test)]
struct TestClonePause {
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[cfg(test)]
impl TestClonePause {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        })
    }
}

/// Verifies that `path` is a non-empty existing directory on disk.
pub fn verify_workdir_exists(path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() {
        bail!("workdir path is empty");
    }
    let meta = std::fs::metadata(path)
        .with_context(|| format!("workdir {} does not exist", path.display()))?;
    if !meta.is_dir() {
        bail!("workdir {} is not a directory", path.display());
    }
    Ok(())
}

/// Verifies that a git worktree directory `path` exists on disk as a directory and contains
/// its `.git` metadata (linked worktree gitfile or `.git` directory).
pub fn verify_worktree_dir(path: &Path) -> Result<()> {
    verify_workdir_exists(path)?;
    if !path.join(".git").exists() {
        bail!("worktree {} is missing .git metadata", path.display());
    }
    Ok(())
}

/// Creates, tracks, and safely cleans up daemon-owned git worktrees under
/// `$BOARD_HOME/worktrees/<repo-slug>/<run-or-task-id>`.
#[derive(Clone)]
pub struct WorktreeManager {
    home: Home,
    root: PathBuf,
    store: Arc<dyn WorktreeStore>,
    build_cache_lock: Arc<tokio::sync::RwLock<()>>,
    active_build_cache_staging: Arc<Mutex<BTreeSet<String>>>,
    build_cache_policy: Arc<std::sync::RwLock<BuildCachePolicy>>,
    orca_setup_policy: Arc<std::sync::RwLock<OrcaSetupPolicy>>,
    dirty_worktree_retention: Arc<std::sync::RwLock<TimeDelta>>,
    closed_task_dirty_grace: Arc<std::sync::RwLock<TimeDelta>>,
    last_closed_dirty_check: Arc<Mutex<Option<Timestamp>>>,
    #[cfg(test)]
    cloner: BuildCacheCloner,
    #[cfg(test)]
    bun_bin: Option<Option<PathBuf>>,
    #[cfg(test)]
    orca_setup_timeout: Option<Duration>,
    #[cfg(test)]
    clone_pause: Option<Arc<TestClonePause>>,
}

impl WorktreeManager {
    /// Creates a manager storing worktrees under `$BOARD_HOME/worktrees` and persisting
    /// records in `$BOARD_HOME/state/daemon.db`'s `worktrees` table (importing any legacy
    /// `state/worktrees.json` on first open; falls back to [`JsonWorktreeStore`] only if
    /// SQLite cannot open).
    pub fn for_home(home: Home) -> Self {
        let store: Arc<dyn WorktreeStore> =
            match crate::local_db::SqliteWorktreeStore::open_for_home(&home) {
                Ok(sqlite) => Arc::new(sqlite),
                Err(err) => {
                    tracing::warn!(
                        "opening daemon.db for worktree persistence failed ({err:#}); falling back to worktrees.json"
                    );
                    Arc::new(JsonWorktreeStore::new(home.clone()))
                }
            };
        Self::with_store(home, store)
    }

    /// Creates a manager with an explicit [`WorktreeStore`] backend (for tests or Slice 1.3
    /// `daemon.db`).
    pub fn with_store(home: Home, store: Arc<dyn WorktreeStore>) -> Self {
        let root = home.root().join("worktrees");
        Self {
            home,
            root,
            store,
            build_cache_lock: Arc::new(tokio::sync::RwLock::new(())),
            active_build_cache_staging: Arc::new(Mutex::new(BTreeSet::new())),
            build_cache_policy: Arc::new(std::sync::RwLock::new(BuildCachePolicy::default())),
            orca_setup_policy: Arc::new(std::sync::RwLock::new(OrcaSetupPolicy::default())),
            dirty_worktree_retention: Arc::new(std::sync::RwLock::new(DIRTY_WORKTREE_RETENTION)),
            closed_task_dirty_grace: Arc::new(std::sync::RwLock::new(
                CLOSED_TASK_DIRTY_WORKTREE_GRACE,
            )),
            last_closed_dirty_check: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            cloner: BuildCacheCloner::CowOnly,
            #[cfg(test)]
            bun_bin: None,
            #[cfg(test)]
            orca_setup_timeout: None,
            #[cfg(test)]
            clone_pause: None,
        }
    }

    /// Test-only helper allowing orchestration tests on non-reflink filesystems (such as
    /// Linux ext4 CI runners) to fall back to a copy when CoW reflink is unavailable.
    /// Production always uses [`BuildCacheCloner::CowOnly`].
    #[cfg(test)]
    #[must_use]
    pub fn with_test_copy_fallback(mut self) -> Self {
        self.cloner = BuildCacheCloner::TestCopyIfUnsupported;
        self
    }

    /// Test-only helper overriding the `bun` binary used by [`Self::seed_bun_deps`] (pass
    /// `None` to simulate a host without `bun` installed).
    #[cfg(test)]
    #[must_use]
    pub fn with_bun_bin(mut self, bin: Option<PathBuf>) -> Self {
        self.bun_bin = Some(bin);
        self
    }

    /// Test-only helper overriding the bounded timeout used by [`Self::run_orca_setup`].
    #[cfg(test)]
    #[must_use]
    pub fn with_orca_setup_timeout(mut self, timeout: Duration) -> Self {
        self.orca_setup_timeout = Some(timeout);
        self
    }

    #[cfg(test)]
    #[must_use]
    fn with_clone_pause(mut self, pause: Arc<TestClonePause>) -> Self {
        self.clone_pause = Some(pause);
        self
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn store(&self) -> &Arc<dyn WorktreeStore> {
        &self.store
    }

    pub fn records(&self) -> Result<Vec<WorktreeRecord>> {
        self.store.list()
    }

    /// Returns the active [`BuildCachePolicy`] applied to stashing and pruning.
    pub fn build_cache_policy(&self) -> BuildCachePolicy {
        *self
            .build_cache_policy
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Updates the active [`BuildCachePolicy`] (for startup configuration and hot-reload).
    pub fn set_build_cache_policy(&self, policy: BuildCachePolicy) {
        *self
            .build_cache_policy
            .write()
            .unwrap_or_else(PoisonError::into_inner) = policy;
    }

    /// Builder-style helper setting the initial [`BuildCachePolicy`].
    #[must_use]
    pub fn with_build_cache_policy(self, policy: BuildCachePolicy) -> Self {
        self.set_build_cache_policy(policy);
        self
    }

    /// Returns the active [`OrcaSetupPolicy`] governing opt-in `orca.yaml` setup hooks.
    pub fn orca_setup_policy(&self) -> OrcaSetupPolicy {
        self.orca_setup_policy
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Updates the active [`OrcaSetupPolicy`] (for startup configuration and hot-reload).
    pub fn set_orca_setup_policy(&self, policy: OrcaSetupPolicy) {
        *self
            .orca_setup_policy
            .write()
            .unwrap_or_else(PoisonError::into_inner) = policy;
    }

    /// Builder-style helper setting the initial [`OrcaSetupPolicy`].
    #[must_use]
    pub fn with_orca_setup_policy(self, policy: OrcaSetupPolicy) -> Self {
        self.set_orca_setup_policy(policy);
        self
    }

    /// Retention window for [`WorktreeStatus::DirtySkipped`] / [`WorktreeStatus::Kept`]
    /// worktrees before archiving their uncommitted changes and reaping the directory.
    pub fn dirty_worktree_retention(&self) -> TimeDelta {
        *self
            .dirty_worktree_retention
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Builder-style helper overriding the dirty/kept worktree retention window.
    #[must_use]
    pub fn with_dirty_worktree_retention(self, retention: TimeDelta) -> Self {
        *self
            .dirty_worktree_retention
            .write()
            .unwrap_or_else(PoisonError::into_inner) = retention;
        self
    }

    /// Grace window before archiving and reaping dirty/kept worktrees belonging to closed
    /// (`done`/`dropped`) tasks or terminal `review/*` runs.
    pub fn closed_task_dirty_grace(&self) -> TimeDelta {
        *self
            .closed_task_dirty_grace
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Builder-style helper overriding the closed-task / terminal-review dirty worktree grace.
    #[must_use]
    pub fn with_closed_task_dirty_grace(self, grace: TimeDelta) -> Self {
        *self
            .closed_task_dirty_grace
            .write()
            .unwrap_or_else(PoisonError::into_inner) = grace;
        self
    }

    /// Returns `true` when at least [`CLOSED_DIRTY_WORKTREE_CHECK_INTERVAL`] has elapsed since
    /// the last server check for closed-task dirty worktrees.
    pub fn should_check_closed_dirty_worktrees(&self, now: Timestamp) -> bool {
        self.last_closed_dirty_check
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none_or(|last| now - last >= CLOSED_DIRTY_WORKTREE_CHECK_INTERVAL)
    }

    /// Records the timestamp of a server check for closed-task dirty worktrees.
    pub fn mark_closed_dirty_worktrees_checked(&self, now: Timestamp) {
        *self
            .last_closed_dirty_check
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(now);
    }

    /// Directory storing archived dirty-worktree patch snapshots (`$BOARD_HOME/state/worktree-archives`).
    pub fn worktree_archive_dir(&self) -> PathBuf {
        self.home.state_dir().join(WORKTREE_ARCHIVE_DIR_NAME)
    }

    /// Creates an isolated git worktree for `spec` at
    /// `$BOARD_HOME/worktrees/<repo-slug>/<id>` via `git worktree add -b <branch> <path> <base>`.
    ///
    /// - If `spec.branch` already exists in `project`, strips any existing
    ///   `-YYYYMMDD-HHMMSS(-N)` suffix and appends `-YYYYMMDD-HHMMSS` (plus a numeric suffix
    ///   if called twice in the same second) so existing branches and worktrees are never
    ///   overwritten and retries never nest timestamps.
    /// - If the target directory already exists on disk, suffixes the directory name so an
    ///   earlier dirty worktree is never clobbered.
    /// - Persists the [`WorktreeRecord`] before calling `git worktree add` (write-before-act),
    ///   removing the record if `git` fails without creating the directory.
    pub async fn create(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        id: &str,
        spec: &NewWorktree,
        purpose: WorktreePurpose,
        now: Timestamp,
    ) -> Result<WorktreeHandle> {
        let slug = repo_slug(repo_key, project);
        let branch = unique_branch(project, spec.branch.clone(), now).await?;
        let base_dir = self.root.join(&slug);
        tokio::fs::create_dir_all(&base_dir)
            .await
            .with_context(|| format!("creating {}", base_dir.display()))?;

        let (record_id, path) = unique_worktree_entry(&self.store, &slug, &base_dir, id, now)?;
        let record = WorktreeRecord {
            id: record_id.clone(),
            repo_slug: slug.clone(),
            repo_root: project.to_path_buf(),
            path: path.clone(),
            branch: branch.clone(),
            base: spec.base.clone(),
            status: WorktreeStatus::Active,
            created_at: now,
            last_used_at: now,
            cleanup_note: None,
            cleanup_attempts: 0,
            next_cleanup_retry_at: None,
            last_cleanup_error: None,
        };
        // Write-before-act: record intent before git creates files on disk.
        self.store.upsert(record)?;

        let path_str = path.to_string_lossy().into_owned();
        let out = git(
            project,
            &[
                "worktree", "add", "--quiet", "-b", &branch, &path_str, &spec.base,
            ],
            WORKTREE_OP,
        )
        .await;
        match out {
            Ok(out) if out.ok => {
                self.verify_created_worktree(
                    project,
                    &slug,
                    &record_id,
                    &path,
                    &branch,
                    &spec.base,
                    "post_git_worktree_add",
                    now,
                )
                .await?;
                // Review worktrees (and any `review/*` branch as defense-in-depth) never run
                // `orca.yaml` setup hooks. Worker worktrees run them only when explicitly
                // opted in via `[orca_setup]`, reading `orca.yaml` and any executed script
                // strictly from the trusted main checkout or configured allowlist.
                if purpose == WorktreePurpose::Review || spec.branch.starts_with("review/") {
                    self.record_orca_setup_skipped_review(project, repo_key, &path, now)
                        .await;
                } else {
                    self.run_orca_setup(project, repo_key, &path, now).await;
                }
                // Best-effort: pre-install git-ignored Bun dependencies so direct
                // `bun --bun vp ...` calls work on turn 1 without dirtying the worktree.
                self.seed_bun_deps(&path, now).await;
                self.verify_created_worktree(
                    project,
                    &slug,
                    &record_id,
                    &path,
                    &branch,
                    &spec.base,
                    "post_create_setup",
                    now,
                )
                .await?;
                Ok(WorktreeHandle {
                    id: record_id,
                    repo_slug: slug,
                    repo_root: project.to_path_buf(),
                    path,
                    branch,
                    base: spec.base.clone(),
                })
            }
            Ok(out) => {
                if !path.exists() {
                    let _ = self.store.remove(&record_id);
                }
                bail!(
                    "git worktree add -b {branch} {} {} in {} failed: {}",
                    path.display(),
                    spec.base,
                    project.display(),
                    out.stderr.trim()
                );
            }
            Err(err) => {
                if !path.exists() {
                    let _ = self.store.remove(&record_id);
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn verify_created_worktree(
        &self,
        project: &Path,
        slug: &str,
        record_id: &str,
        path: &Path,
        branch: &str,
        base: &str,
        stage: &str,
        now: Timestamp,
    ) -> Result<()> {
        if let Err(err) = verify_worktree_dir(path) {
            let error_msg = format!("{err:#}");
            let _ = state::append_worktree_event(
                &self.home,
                &serde_json::json!({
                    "at": now,
                    "action": "create_verify_failed",
                    "id": record_id,
                    "repo_slug": slug,
                    "repo_root": project,
                    "path": path,
                    "branch": branch,
                    "base": base,
                    "stage": stage,
                    "error": error_msg,
                }),
            );
            let _ = self.store.remove(record_id);
            let _ = git(project, &["worktree", "prune"], LOCAL).await;
            bail!(
                "worktree {record_id} ({}) failed verification at {stage}: {error_msg}",
                path.display()
            );
        }
        Ok(())
    }

    /// Resolves and creates a daemon-owned worktree for a worker of `task`; returns
    /// `Ok(None)` when `project` is not the top of a git repository (non-git folders start
    /// in-place cleanly).
    pub async fn prepare_worker(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        task: &TaskId,
        run_id: &str,
        now: Timestamp,
    ) -> Result<Option<WorktreeHandle>> {
        let Some(spec) = worker_worktree(project, task, now).await? else {
            return Ok(None);
        };
        let handle = self
            .create(
                project,
                repo_key,
                run_id,
                &spec,
                WorktreePurpose::Worker,
                now,
            )
            .await?;
        Ok(Some(handle))
    }

    /// Resolves and creates a daemon-owned worktree for a review judge of `task`; returns
    /// `Ok(None)` when `project` is not the top of a git repository.
    pub async fn prepare_review(
        &self,
        project: &Path,
        repo_key: Option<&str>,
        task: &TaskId,
        run_id: &str,
        target: ReviewTarget<'_>,
        now: Timestamp,
    ) -> Result<Option<PreparedReviewWorktree>> {
        let Some(resolved) = review_worktree(project, task, target, now).await? else {
            return Ok(None);
        };
        let handle = self
            .create(
                project,
                repo_key,
                run_id,
                &resolved.worktree,
                WorktreePurpose::Review,
                now,
            )
            .await?;
        Ok(Some(PreparedReviewWorktree {
            handle,
            source: resolved.source,
            fetch_error: resolved.fetch_error,
        }))
    }

    /// Safely cleans up the tracked worktree `id` after its run has ended.
    ///
    /// - Clean worktrees are removed with `git worktree remove <path>` (without `--force`)
    ///   and dropped from the store. Non-review branch refs (such as `task/*`) are preserved;
    ///   daemon-created ephemeral `review/*` branch refs are deleted via `git branch -D` once
    ///   verified to have no unique unpushed commits (otherwise preserved and recorded in
    ///   `$BOARD_HOME/state/worktree-events.jsonl` per the Trail Rule).
    /// - Dirty worktrees (uncommitted, staged, or untracked files) are **never** deleted
    ///   silently: they (and their local branches) are left intact on disk, marked
    ///   [`WorktreeStatus::DirtySkipped`], and recorded in
    ///   `$BOARD_HOME/state/worktree-events.jsonl` (Trail Rule).
    /// - Missing directories are pruned best-effort, any safe ephemeral `review/*` branch ref
    ///   is deleted, and the record is dropped from the store.
    pub async fn cleanup(&self, id: &str, now: Timestamp) -> Result<Option<CleanupOutcome>> {
        let Some(mut record) = self.store.get(id)? else {
            return Ok(None);
        };
        if !record.path.exists() {
            let branch_cleanup = if record.repo_root.exists() {
                let _ = git(&record.repo_root, &["worktree", "prune"], LOCAL).await;
                self.finalize_branch_cleanup(&record, now).await?
            } else {
                BranchCleanup::AlreadyAbsent
            };
            let _ = state::append_worktree_event(
                &self.home,
                &serde_json::json!({
                    "at": now,
                    "action": "already_gone",
                    "id": record.id,
                    "repo_slug": record.repo_slug,
                    "repo_root": record.repo_root,
                    "path": record.path,
                    "branch": record.branch,
                    "base": record.base,
                    "branch_deleted": matches!(branch_cleanup, BranchCleanup::Deleted),
                }),
            );
            self.store.remove(id)?;
            return Ok(Some(CleanupOutcome::AlreadyGone {
                id: record.id,
                path: record.path,
                branch: record.branch,
            }));
        }

        match git(
            &record.path,
            &["status", "--porcelain", "--untracked-files=normal"],
            LOCAL,
        )
        .await
        {
            Ok(out) if out.ok => {
                let all_dirty: Vec<String> = out
                    .stdout
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(str::to_owned)
                    .collect();
                if !all_dirty.is_empty() {
                    let dirty_count = all_dirty.len();
                    let dirty_entries: Vec<String> =
                        all_dirty.into_iter().take(DIRTY_ENTRIES_MAX).collect();
                    let trail_path = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "cleanup_skipped_dirty",
                            "id": record.id,
                            "repo_slug": record.repo_slug,
                            "repo_root": record.repo_root,
                            "path": record.path,
                            "branch": record.branch,
                            "base": record.base,
                            "dirty_count": dirty_count,
                            "dirty_entries": dirty_entries,
                            "reason": "refused to remove worktree with uncommitted or untracked files",
                        }),
                    )?;
                    record.status = WorktreeStatus::DirtySkipped;
                    record.last_used_at = now;
                    record.cleanup_note = Some(format!(
                        "dirty worktree left intact ({dirty_count} entries); see {}",
                        trail_path.display()
                    ));
                    record.cleanup_attempts = 0;
                    record.next_cleanup_retry_at = None;
                    record.last_cleanup_error = None;
                    self.store.upsert(record.clone())?;
                    tracing::warn!(
                        "worktree {} ({}) has {dirty_count} uncommitted/untracked entries; \
                         left intact on disk (trail: {})",
                        record.id,
                        record.path.display(),
                        trail_path.display()
                    );
                    return Ok(Some(CleanupOutcome::SkippedDirty {
                        id: record.id,
                        path: record.path,
                        branch: record.branch,
                        dirty_entries,
                        trail_path,
                    }));
                }
            }
            Ok(out) => {
                let error = format!("git status failed: {}", out.stderr.trim());
                let permanent = is_permanent_cleanup_error(&error, &record.path);
                return self
                    .record_cleanup_error(record, error, permanent, now)
                    .map(Some);
            }
            Err(err) => {
                let error = format!("git status failed: {err:#}");
                return self
                    .record_cleanup_error(record, error, false, now)
                    .map(Some);
            }
        }

        let path_str = record.path.to_string_lossy().into_owned();
        match git(
            &record.repo_root,
            &["worktree", "remove", &path_str],
            WORKTREE_OP,
        )
        .await
        {
            Ok(out) if out.ok => {
                let branch_cleanup = self.finalize_branch_cleanup(&record, now).await?;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "removed",
                        "id": record.id,
                        "repo_slug": record.repo_slug,
                        "repo_root": record.repo_root,
                        "path": record.path,
                        "branch": record.branch,
                        "base": record.base,
                        "branch_deleted": matches!(branch_cleanup, BranchCleanup::Deleted),
                    }),
                );
                self.store.remove(id)?;
                Ok(Some(CleanupOutcome::Removed {
                    id: record.id,
                    path: record.path,
                    branch: record.branch,
                }))
            }
            Ok(out) => {
                let error = format!("git worktree remove failed: {}", out.stderr.trim());
                let permanent = is_permanent_cleanup_error(&error, &record.path);
                self.record_cleanup_error(record, error, permanent, now)
                    .map(Some)
            }
            Err(err) => {
                let error = format!("git worktree remove failed: {err:#}");
                self.record_cleanup_error(record, error, false, now)
                    .map(Some)
            }
        }
    }

    async fn finalize_branch_cleanup(
        &self,
        record: &WorktreeRecord,
        now: Timestamp,
    ) -> Result<BranchCleanup> {
        let outcome = cleanup_ephemeral_review_branch(record).await;
        match &outcome {
            BranchCleanup::KeptUnpushed {
                unique_commits,
                head_sha,
            } => {
                let trail_path = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "branch_cleanup_skipped_unpushed",
                        "id": record.id,
                        "repo_slug": record.repo_slug,
                        "repo_root": record.repo_root,
                        "path": record.path,
                        "branch": record.branch,
                        "base": record.base,
                        "head_sha": head_sha,
                        "unique_commits": unique_commits,
                        "reason": "refused to delete local review branch with unique unpushed commits",
                    }),
                )?;
                tracing::warn!(
                    "review branch {} for worktree {} has {unique_commits} unique unpushed \
                     commit(s) (HEAD {head_sha}); left intact (trail: {})",
                    record.branch,
                    record.id,
                    trail_path.display()
                );
            }
            BranchCleanup::Failed { error } => {
                let trail_path = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "branch_cleanup_failed",
                        "id": record.id,
                        "repo_slug": record.repo_slug,
                        "repo_root": record.repo_root,
                        "path": record.path,
                        "branch": record.branch,
                        "base": record.base,
                        "error": error,
                    }),
                )?;
                tracing::warn!(
                    "could not delete ephemeral review branch {} for worktree {} ({error}); \
                     left intact (trail: {})",
                    record.branch,
                    record.id,
                    trail_path.display()
                );
            }
            BranchCleanup::PreservedNonReview
            | BranchCleanup::AlreadyAbsent
            | BranchCleanup::Deleted => {}
        }
        Ok(outcome)
    }

    fn record_cleanup_error(
        &self,
        mut record: WorktreeRecord,
        error: String,
        permanent: bool,
        now: Timestamp,
    ) -> Result<CleanupOutcome> {
        let attempts = record.cleanup_attempts.saturating_add(1);
        let should_park = permanent || attempts >= CLEANUP_ERROR_MAX_ATTEMPTS;
        let same_error = record.last_cleanup_error.as_deref() == Some(error.as_str());

        if should_park {
            let reason = if permanent {
                "permanent worktree cleanup error; parked without further automatic retries"
                    .to_owned()
            } else {
                format!(
                    "transient worktree cleanup error exceeded {CLEANUP_ERROR_MAX_ATTEMPTS} \
                     attempts; parked without further automatic retries"
                )
            };
            let already_parked_same_error =
                record.status == WorktreeStatus::CleanupParked && same_error;
            let trail_path = if already_parked_same_error {
                tracing::debug!(
                    "worktree {} ({}) cleanup remains parked with unchanged error ({error}); \
                     skipping duplicate trail record",
                    record.id,
                    record.path.display(),
                );
                self.home.state_dir().join("worktree-events.jsonl")
            } else {
                let trail_path = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "cleanup_parked_error",
                        "id": record.id,
                        "repo_slug": record.repo_slug,
                        "repo_root": record.repo_root,
                        "path": record.path,
                        "branch": record.branch,
                        "base": record.base,
                        "error": error,
                        "attempts": attempts,
                        "max_attempts": CLEANUP_ERROR_MAX_ATTEMPTS,
                        "permanent": permanent,
                        "reason": reason,
                    }),
                )?;
                tracing::warn!(
                    "worktree {} ({}) cleanup parked ({reason}: {error}); left intact on disk \
                     (trail: {})",
                    record.id,
                    record.path.display(),
                    trail_path.display()
                );
                trail_path
            };
            record.status = WorktreeStatus::CleanupParked;
            record.last_used_at = now;
            record.cleanup_attempts = attempts;
            record.next_cleanup_retry_at = None;
            record.last_cleanup_error = Some(error.clone());
            record.cleanup_note = Some(format!(
                "cleanup parked ({}): {error}; see {}",
                if permanent {
                    "permanent error"
                } else {
                    "max retries reached"
                },
                trail_path.display()
            ));
            self.store.upsert(record.clone())?;
            return Ok(CleanupOutcome::ParkedError {
                id: record.id,
                path: record.path,
                branch: record.branch,
                error,
                permanent,
                attempts,
                trail_path,
            });
        }

        let delay = cleanup_retry_delay(attempts);
        let next_retry_at = now + delay;
        let duplicate_error = record.status == WorktreeStatus::CleanupError && same_error;
        let trail_path = if duplicate_error {
            tracing::debug!(
                "worktree {} ({}) cleanup retry {attempts}/{CLEANUP_ERROR_MAX_ATTEMPTS} failed \
                 with unchanged error ({error}); next retry at {next_retry_at}",
                record.id,
                record.path.display(),
            );
            self.home.state_dir().join("worktree-events.jsonl")
        } else {
            let trail_path = state::append_worktree_event(
                &self.home,
                &serde_json::json!({
                    "at": now,
                    "action": "cleanup_skipped_error",
                    "id": record.id,
                    "repo_slug": record.repo_slug,
                    "repo_root": record.repo_root,
                    "path": record.path,
                    "branch": record.branch,
                    "base": record.base,
                    "error": error,
                    "attempt": attempts,
                    "max_attempts": CLEANUP_ERROR_MAX_ATTEMPTS,
                    "next_retry_at": next_retry_at,
                    "permanent": false,
                }),
            )?;
            tracing::warn!(
                "worktree {} ({}) could not be removed (attempt \
                 {attempts}/{CLEANUP_ERROR_MAX_ATTEMPTS}, next retry at {next_retry_at}: \
                 {error}); left intact on disk (trail: {})",
                record.id,
                record.path.display(),
                trail_path.display()
            );
            trail_path
        };
        record.status = WorktreeStatus::CleanupError;
        record.last_used_at = now;
        record.cleanup_attempts = attempts;
        record.next_cleanup_retry_at = Some(next_retry_at);
        record.last_cleanup_error = Some(error.clone());
        record.cleanup_note = Some(format!(
            "{error} (attempt {attempts}/{CLEANUP_ERROR_MAX_ATTEMPTS}, next retry at \
             {next_retry_at}); see {}",
            trail_path.display()
        ));
        self.store.upsert(record.clone())?;
        Ok(CleanupOutcome::SkippedError {
            id: record.id,
            path: record.path,
            branch: record.branch,
            error,
            trail_path,
        })
    }

    /// Cleans up all tracked worktrees whose `id` is not in `active_ids` and that have not
    /// been parked in [`WorktreeStatus::DirtySkipped`] or [`WorktreeStatus::CleanupParked`].
    /// Transient [`WorktreeStatus::CleanupError`] records are retried automatically once
    /// their exponential backoff (`next_cleanup_retry_at`) has elapsed, up to
    /// [`CLEANUP_ERROR_MAX_ATTEMPTS`] attempts before parking.
    pub async fn cleanup_ended(
        &self,
        active_ids: &BTreeSet<String>,
        now: Timestamp,
    ) -> Result<Vec<CleanupOutcome>> {
        let mut outcomes = Vec::new();
        for record in self.store.list()? {
            if active_ids.contains(&record.id) || !record.is_cleanup_due(now) {
                continue;
            }
            if let Some(outcome) = self.cleanup(&record.id, now).await? {
                outcomes.push(outcome);
            }
        }
        Ok(outcomes)
    }

    /// Archives uncommitted tracked and untracked changes from a dirty/kept ended worktree
    /// into `$BOARD_HOME/state/worktree-archives/` (Trail Rule: archive and event written
    /// before removal, failing closed on archive/status errors), then removes the worktree
    /// directory via `git worktree remove --force` while preserving non-review branch refs and
    /// all local commits.
    ///
    /// If the worktree is already absent or clean on disk, delegates to [`Self::cleanup`].
    pub async fn archive_and_remove_dirty(
        &self,
        id: &str,
        reason: &str,
        now: Timestamp,
    ) -> Result<Option<CleanupOutcome>> {
        let Some(record) = self.store.get(id)? else {
            return Ok(None);
        };
        if !record.path.exists() {
            return self.cleanup(id, now).await;
        }

        let all_dirty = match git(
            &record.path,
            &["status", "--porcelain", "--untracked-files=normal"],
            LOCAL,
        )
        .await
        {
            Ok(out) if out.ok => out
                .stdout
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(str::to_owned)
                .collect::<Vec<String>>(),
            Ok(out) => {
                let error = format!("git status failed: {}", out.stderr.trim());
                let permanent = is_permanent_cleanup_error(&error, &record.path);
                return self
                    .record_cleanup_error(record, error, permanent, now)
                    .map(Some);
            }
            Err(err) => {
                let error = format!("git status failed: {err:#}");
                return self
                    .record_cleanup_error(record, error, false, now)
                    .map(Some);
            }
        };

        if all_dirty.is_empty() {
            return self.cleanup(id, now).await;
        }

        let dirty_count = all_dirty.len();
        let dirty_entries: Vec<String> = all_dirty.into_iter().take(DIRTY_ENTRIES_MAX).collect();
        let head_sha = git(&record.path, &["rev-parse", "--verify", "HEAD"], LOCAL)
            .await
            .ok()
            .filter(|out| out.ok)
            .map(|out| out.stdout.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown".to_owned());

        // Trail Rule ("Record before you act"): persist patch archive and event before removing
        // the dirty worktree directory. Fail closed if writing either fails.
        let archive_path = self
            .write_dirty_worktree_archive(
                &record,
                &head_sha,
                reason,
                dirty_count,
                &dirty_entries,
                now,
            )
            .await?;
        let _ = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "dirty_worktree_archived",
                "id": record.id,
                "repo_slug": record.repo_slug,
                "repo_root": record.repo_root,
                "path": record.path,
                "branch": record.branch,
                "base": record.base,
                "head_sha": head_sha,
                "dirty_count": dirty_count,
                "dirty_entries": dirty_entries,
                "archive_path": archive_path,
                "reason": reason,
            }),
        )?;

        let path_str = record.path.to_string_lossy().into_owned();
        match git(
            &record.repo_root,
            &["worktree", "remove", "--force", &path_str],
            WORKTREE_OP,
        )
        .await
        {
            Ok(out) if out.ok => {
                let branch_cleanup = self.finalize_branch_cleanup(&record, now).await?;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "archived_and_removed",
                        "id": record.id,
                        "repo_slug": record.repo_slug,
                        "repo_root": record.repo_root,
                        "path": record.path,
                        "branch": record.branch,
                        "base": record.base,
                        "head_sha": head_sha,
                        "dirty_count": dirty_count,
                        "archive_path": archive_path,
                        "reason": reason,
                        "branch_deleted": matches!(branch_cleanup, BranchCleanup::Deleted),
                    }),
                );
                self.store.remove(id)?;
                Ok(Some(CleanupOutcome::ArchivedAndRemoved {
                    id: record.id,
                    path: record.path,
                    branch: record.branch,
                    archive_path,
                    dirty_count,
                }))
            }
            Ok(out) => {
                let error = format!("git worktree remove --force failed: {}", out.stderr.trim());
                let permanent = is_permanent_cleanup_error(&error, &record.path);
                self.record_cleanup_error(record, error, permanent, now)
                    .map(Some)
            }
            Err(err) => {
                let error = format!("git worktree remove --force failed: {err:#}");
                self.record_cleanup_error(record, error, false, now)
                    .map(Some)
            }
        }
    }

    async fn write_dirty_worktree_archive(
        &self,
        record: &WorktreeRecord,
        head_sha: &str,
        reason: &str,
        dirty_count: usize,
        dirty_entries: &[String],
        now: Timestamp,
    ) -> Result<PathBuf> {
        let dir = self.worktree_archive_dir();
        tokio::fs::create_dir_all(&dir)
            .await
            .with_context(|| format!("creating {}", dir.display()))?;

        let safe_id = safe_segment(&record.id);
        let stamp = now.format("%Y%m%d-%H%M%S");
        let seq = COW_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let archive_path = dir.join(format!("{safe_id}-{stamp}-{seq}.patch"));
        let tmp_path = dir.join(format!(".{safe_id}-{stamp}-{seq}.tmp"));

        let mut buf = String::new();
        buf.push_str("# agent-board archived dirty worktree snapshot\n");
        buf.push_str(&format!("# id: {}\n", record.id));
        buf.push_str(&format!("# path: {}\n", record.path.display()));
        buf.push_str(&format!("# repo_root: {}\n", record.repo_root.display()));
        buf.push_str(&format!("# branch: {}\n", record.branch));
        buf.push_str(&format!("# base: {}\n", record.base));
        buf.push_str(&format!("# head_sha: {head_sha}\n"));
        buf.push_str(&format!("# archived_at: {}\n", now.to_rfc3339()));
        buf.push_str(&format!("# reason: {reason}\n"));
        buf.push_str(&format!("# dirty_count: {dirty_count}\n"));
        for entry in dirty_entries {
            buf.push_str(&format!("# status: {entry}\n"));
        }
        buf.push('\n');

        // Tracked staged + unstaged diff against HEAD.
        let diff_out = git(&record.path, &["diff", "HEAD", "--no-color"], LOCAL).await;
        match diff_out {
            Ok(out) if out.ok => {
                if !out.stdout.is_empty() {
                    buf.push_str("# --- tracked diff (git diff HEAD) ---\n");
                    append_bounded(&mut buf, &out.stdout, WORKTREE_ARCHIVE_MAX_BYTES);
                    if !buf.ends_with('\n') {
                        buf.push('\n');
                    }
                }
            }
            Ok(out) => {
                buf.push_str(&format!(
                    "# --- git diff HEAD failed: {} ---\n",
                    out.stderr.trim()
                ));
            }
            Err(err) => {
                buf.push_str(&format!("# --- git diff HEAD failed: {err:#} ---\n"));
            }
        }

        // Untracked non-ignored files (skipping giant build/cache artifacts and binaries).
        if let Ok(out) = git(
            &record.path,
            &["ls-files", "--others", "--exclude-standard", "-z"],
            LOCAL,
        )
        .await
            && out.ok
        {
            let mut skipped: Vec<String> = Vec::new();
            for rel in out.stdout.split('\0').filter(|s| !s.is_empty()) {
                if is_build_artifact_rel_path(rel) {
                    skipped.push(format!("{rel} (build/cache artifact)"));
                    continue;
                }
                let full = record.path.join(rel);
                let Ok(meta) = tokio::fs::symlink_metadata(&full).await else {
                    skipped.push(format!("{rel} (unreadable metadata)"));
                    continue;
                };
                if !meta.file_type().is_file() {
                    skipped.push(format!("{rel} (non-regular file)"));
                    continue;
                }
                if meta.len() > WORKTREE_ARCHIVE_UNTRACKED_FILE_MAX_BYTES {
                    skipped.push(format!("{rel} ({} bytes > limit)", meta.len()));
                    continue;
                }
                if buf.len() >= WORKTREE_ARCHIVE_MAX_BYTES {
                    skipped.push(format!("{rel} (archive size budget reached)"));
                    continue;
                }
                match tokio::fs::read(&full).await {
                    Ok(bytes) => match String::from_utf8(bytes) {
                        Ok(text) => {
                            let header = format!("\n# --- untracked file: {rel} ---\n");
                            append_bounded(&mut buf, &header, WORKTREE_ARCHIVE_MAX_BYTES);
                            append_bounded(&mut buf, &text, WORKTREE_ARCHIVE_MAX_BYTES);
                            if !buf.ends_with('\n') {
                                buf.push('\n');
                            }
                        }
                        Err(_) => skipped.push(format!("{rel} (binary/non-UTF-8)")),
                    },
                    Err(err) => skipped.push(format!("{rel} (read error: {err})")),
                }
            }
            if !skipped.is_empty() {
                buf.push_str("\n# --- skipped untracked files ---\n");
                for line in skipped.into_iter().take(DIRTY_ENTRIES_MAX) {
                    buf.push_str(&format!("# skipped: {line}\n"));
                }
            }
        }

        tokio::fs::write(&tmp_path, buf.as_bytes())
            .await
            .with_context(|| format!("writing {}", tmp_path.display()))?;
        tokio::fs::rename(&tmp_path, &archive_path)
            .await
            .with_context(|| {
                format!(
                    "renaming {} -> {}",
                    tmp_path.display(),
                    archive_path.display()
                )
            })?;
        Ok(archive_path)
    }

    /// Scans `$BOARD_HOME/worktrees/<repo-slug>/<entry>` for linked git worktree directories
    /// that are NOT tracked in [`WorktreeStore`] and NOT owned by any active run:
    /// - Clean untracked worktrees are removed immediately via `git worktree remove` (without
    ///   `--force`) and recorded in `$BOARD_HOME/state/worktree-events.jsonl`.
    /// - Dirty untracked worktrees are adopted into [`WorktreeStore`] as
    ///   [`WorktreeStatus::DirtySkipped`] (preserving directory mtime as `last_used_at`) so
    ///   they enter the bounded dirty-retention / closed-task archival lifecycle without ever
    ///   being silently deleted.
    ///
    /// Skips dotfiles (such as `.build-cache`), symlinks, non-directories, non-linked-worktree
    /// folders (`.git` must be a regular gitfile), and any entry matching `active_ids` or
    /// `active_paths`.
    pub async fn sweep_untracked(
        &self,
        active_ids: &BTreeSet<String>,
        active_paths: &BTreeSet<PathBuf>,
        now: Timestamp,
    ) -> Result<Vec<CleanupOutcome>> {
        if !self.root.is_dir() {
            return Ok(Vec::new());
        }
        let tracked = self.store.list()?;
        let mut known_ids: BTreeSet<String> = BTreeSet::new();
        let mut known_paths: BTreeSet<PathBuf> = BTreeSet::new();
        for rec in tracked {
            known_ids.insert(rec.id);
            known_paths.insert(std::fs::canonicalize(&rec.path).unwrap_or(rec.path));
        }
        let canon_active_paths: BTreeSet<PathBuf> = active_paths
            .iter()
            .map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.clone()))
            .collect();

        let mut outcomes = Vec::new();
        let mut repo_rd = match tokio::fs::read_dir(&self.root).await {
            Ok(rd) => rd,
            Err(_) => return Ok(outcomes),
        };
        while let Ok(Some(repo_entry)) = repo_rd.next_entry().await {
            let repo_name = repo_entry.file_name();
            let Some(repo_slug_str) = repo_name.to_str() else {
                continue;
            };
            if repo_slug_str.starts_with('.') {
                continue;
            }
            let repo_dir = repo_entry.path();
            let Ok(repo_meta) = tokio::fs::symlink_metadata(&repo_dir).await else {
                continue;
            };
            if !repo_meta.file_type().is_dir() {
                continue;
            }

            let mut wt_rd = match tokio::fs::read_dir(&repo_dir).await {
                Ok(rd) => rd,
                Err(_) => continue,
            };
            while let Ok(Some(wt_entry)) = wt_rd.next_entry().await {
                let wt_name = wt_entry.file_name();
                let Some(wt_seg) = wt_name.to_str() else {
                    continue;
                };
                if wt_seg.starts_with('.') {
                    continue;
                }
                let wt_path = wt_entry.path();
                let Ok(wt_meta) = tokio::fs::symlink_metadata(&wt_path).await else {
                    continue;
                };
                if !wt_meta.file_type().is_dir() {
                    continue;
                }
                let id = format!("{repo_slug_str}/{wt_seg}");
                let canon_wt = std::fs::canonicalize(&wt_path).unwrap_or_else(|_| wt_path.clone());
                if known_ids.contains(&id)
                    || known_paths.contains(&canon_wt)
                    || active_ids.contains(&id)
                    || canon_active_paths.contains(&canon_wt)
                {
                    continue;
                }
                // Only touch linked git worktrees (`.git` must be a regular gitfile, never a
                // standalone `.git/` directory or arbitrary non-git folder).
                let Ok(dot_git_meta) = tokio::fs::symlink_metadata(wt_path.join(".git")).await
                else {
                    continue;
                };
                if !dot_git_meta.file_type().is_file() {
                    continue;
                }
                let Ok(common_out) = git(&wt_path, &["rev-parse", "--git-common-dir"], LOCAL).await
                else {
                    continue;
                };
                if !common_out.ok {
                    continue;
                }
                let raw_common = common_out.stdout.trim();
                if raw_common.is_empty() {
                    continue;
                }
                let common_path = {
                    let p = PathBuf::from(raw_common);
                    if p.is_absolute() { p } else { wt_path.join(p) }
                };
                let Some(repo_root) = common_path.parent().map(Path::to_path_buf) else {
                    continue;
                };
                if !repo_root.is_dir() || same_path_paths(&wt_path, &repo_root) {
                    continue;
                }

                let branch = git(&wt_path, &["rev-parse", "--abbrev-ref", "HEAD"], LOCAL)
                    .await
                    .ok()
                    .filter(|out| out.ok)
                    .map(|out| out.stdout.trim().to_owned())
                    .filter(|b| !b.is_empty() && b != "HEAD")
                    .unwrap_or_default();

                let status_out = match git(
                    &wt_path,
                    &["status", "--porcelain", "--untracked-files=normal"],
                    LOCAL,
                )
                .await
                {
                    Ok(out) if out.ok => out,
                    _ => continue,
                };
                let all_dirty: Vec<String> = status_out
                    .stdout
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(str::to_owned)
                    .collect();

                if all_dirty.is_empty() {
                    let path_str = wt_path.to_string_lossy().into_owned();
                    if let Ok(rm_out) =
                        git(&repo_root, &["worktree", "remove", &path_str], WORKTREE_OP).await
                        && rm_out.ok
                    {
                        let synthetic = WorktreeRecord {
                            id: id.clone(),
                            repo_slug: repo_slug_str.to_owned(),
                            repo_root: repo_root.clone(),
                            path: wt_path.clone(),
                            branch: branch.clone(),
                            base: String::new(),
                            status: WorktreeStatus::Released,
                            created_at: now,
                            last_used_at: now,
                            cleanup_note: None,
                            cleanup_attempts: 0,
                            next_cleanup_retry_at: None,
                            last_cleanup_error: None,
                        };
                        let branch_cleanup = self
                            .finalize_branch_cleanup(&synthetic, now)
                            .await
                            .unwrap_or(BranchCleanup::PreservedNonReview);
                        let _ = state::append_worktree_event(
                            &self.home,
                            &serde_json::json!({
                                "at": now,
                                "action": "untracked_worktree_removed",
                                "id": id,
                                "repo_slug": repo_slug_str,
                                "repo_root": repo_root,
                                "path": wt_path,
                                "branch": branch,
                                "branch_deleted": matches!(branch_cleanup, BranchCleanup::Deleted),
                            }),
                        );
                        outcomes.push(CleanupOutcome::Removed {
                            id,
                            path: wt_path,
                            branch,
                        });
                    }
                } else {
                    let dirty_count = all_dirty.len();
                    let dirty_entries: Vec<String> =
                        all_dirty.into_iter().take(DIRTY_ENTRIES_MAX).collect();
                    let mtime = wt_meta
                        .modified()
                        .ok()
                        .map(chrono::DateTime::<chrono::Utc>::from)
                        .map_or(now, |ts| ts.min(now));
                    let trail_path = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "untracked_worktree_dirty_adopted",
                            "id": id,
                            "repo_slug": repo_slug_str,
                            "repo_root": repo_root,
                            "path": wt_path,
                            "branch": branch,
                            "dirty_count": dirty_count,
                            "dirty_entries": dirty_entries,
                            "adopted_last_used_at": mtime,
                            "reason": "adopted untracked dirty worktree into retention tracking",
                        }),
                    )?;
                    let record = WorktreeRecord {
                        id: id.clone(),
                        repo_slug: repo_slug_str.to_owned(),
                        repo_root,
                        path: wt_path.clone(),
                        branch: branch.clone(),
                        base: String::new(),
                        status: WorktreeStatus::DirtySkipped,
                        created_at: mtime,
                        last_used_at: mtime,
                        cleanup_note: Some(format!(
                            "adopted untracked dirty worktree ({dirty_count} entries); see {}",
                            trail_path.display()
                        )),
                        cleanup_attempts: 0,
                        next_cleanup_retry_at: None,
                        last_cleanup_error: None,
                    };
                    self.store.upsert(record)?;
                    outcomes.push(CleanupOutcome::SkippedDirty {
                        id,
                        path: wt_path,
                        branch,
                        dirty_entries,
                        trail_path,
                    });
                }
            }
        }
        Ok(outcomes)
    }

    /// Removes archived dirty-worktree `.patch` files under `$BOARD_HOME/state/worktree-archives/`
    /// whose modification time is at least [`WORKTREE_ARCHIVE_RETENTION`] older than `now`.
    pub fn prune_worktree_archives(&self, now: Timestamp) -> usize {
        let dir = self.worktree_archive_dir();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return 0;
        };
        let mut removed = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("patch") || !path.is_file() {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let Ok(modified) = meta.modified() else {
                continue;
            };
            let mtime: Timestamp = chrono::DateTime::<chrono::Utc>::from(modified);
            if now - mtime >= WORKTREE_ARCHIVE_RETENTION && std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }

    /// Marks a daemon-managed worktree record as [`WorktreeStatus::Kept`] so automatic
    /// [`Self::cleanup_ended`] passes will not remove it, and records a Trail Rule event.
    pub fn mark_kept(
        &self,
        worktree_id: &str,
        reason: &str,
        now: Timestamp,
    ) -> Result<Option<PathBuf>> {
        let Some(mut record) = self.store.get(worktree_id)? else {
            return Ok(None);
        };
        let trail_path = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "empty_worker_cleanup_kept",
                "id": record.id,
                "repo_slug": record.repo_slug,
                "repo_root": record.repo_root,
                "path": record.path,
                "branch": record.branch,
                "base": record.base,
                "reason": reason,
            }),
        )?;
        record.status = WorktreeStatus::Kept;
        record.last_used_at = now;
        record.cleanup_note = Some(format!("{reason}; see {}", trail_path.display()));
        record.cleanup_attempts = 0;
        record.next_cleanup_retry_at = None;
        record.last_cleanup_error = None;
        self.store.upsert(record)?;
        Ok(Some(trail_path))
    }

    /// Safely removes an empty worker worktree (daemon-managed or T3-created) and deletes its
    /// local `task/*` branch when:
    /// - `git status --porcelain` is clean (if the worktree directory exists on disk), and
    /// - the branch tip has no unpushed commits ahead of `origin` (or `base`/default branch
    ///   when no `origin` remote exists).
    ///
    /// Callers must verify that no live thread uses the worktree before calling this method.
    /// Never uses `--force`, never touches the shared `repo_root`, and records every kept,
    /// removed, or failed decision in `$BOARD_HOME/state/worktree-events.jsonl` (Trail Rule).
    pub async fn cleanup_empty_worker_worktree(
        &self,
        req: &EmptyWorkerCleanup<'_>,
        now: Timestamp,
    ) -> Result<EmptyWorkerCleanupOutcome> {
        let branch = req.branch.to_owned();
        if !branch.starts_with("task/") || !valid_branch_name(&branch) {
            let error = format!("refusing to delete non-task or invalid worker branch {branch:?}");
            let trail_path = state::append_worktree_event(
                &self.home,
                &serde_json::json!({
                    "at": now,
                    "action": "empty_worker_cleanup_failed",
                    "repo_root": req.repo_root,
                    "branch": branch,
                    "error": error,
                }),
            )?;
            return Ok(EmptyWorkerCleanupOutcome::Failed {
                branch,
                worktree_path: req.worktree_path.map(Path::to_path_buf),
                error,
                trail_path,
            });
        }

        let record = match req.worktree_id {
            Some(id) => self.store.get(id)?,
            None => None,
        };
        let worktree_path = if let Some(rec) = &record {
            Some(rec.path.clone())
        } else if let Some(path) = req
            .worktree_path
            .filter(|p| !same_path_paths(p, req.repo_root))
        {
            Some(path.to_path_buf())
        } else {
            match find_worktree_for_branch(req.repo_root, &branch).await {
                Ok(found) => found,
                Err(err) => {
                    let error = format!("listing git worktrees for {branch}: {err:#}");
                    let trail_path = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "empty_worker_cleanup_failed",
                            "repo_root": req.repo_root,
                            "branch": branch,
                            "error": error,
                        }),
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path: None,
                        error,
                        trail_path,
                    });
                }
            }
        };

        if let Some(wt_path) = worktree_path.as_deref()
            && same_path_paths(wt_path, req.repo_root)
        {
            let error = format!(
                "refusing to remove shared project checkout {} for branch {branch}",
                wt_path.display()
            );
            let trail_path = state::append_worktree_event(
                &self.home,
                &serde_json::json!({
                    "at": now,
                    "action": "empty_worker_cleanup_failed",
                    "repo_root": req.repo_root,
                    "path": wt_path,
                    "branch": branch,
                    "error": error,
                }),
            )?;
            return Ok(EmptyWorkerCleanupOutcome::Failed {
                branch,
                worktree_path: Some(wt_path.to_path_buf()),
                error,
                trail_path,
            });
        }

        let full_ref = format!("refs/heads/{branch}");
        let branch_head = match git(
            req.repo_root,
            &["rev-parse", "--verify", "--quiet", &full_ref],
            LOCAL,
        )
        .await
        {
            Ok(out) if out.ok => Some(out.stdout.trim().to_owned()),
            Ok(out) if out.stderr.trim().is_empty() => None,
            Ok(out) => {
                let error = format!("checking ref {full_ref}: {}", out.stderr.trim());
                let trail_path = self.record_empty_worker_failure(
                    record,
                    req.repo_root,
                    worktree_path.as_deref(),
                    &branch,
                    &error,
                    false,
                    now,
                )?;
                return Ok(EmptyWorkerCleanupOutcome::Failed {
                    branch,
                    worktree_path,
                    error,
                    trail_path,
                });
            }
            Err(err) => {
                let error = format!("checking ref {full_ref}: {err:#}");
                let trail_path = self.record_empty_worker_failure(
                    record,
                    req.repo_root,
                    worktree_path.as_deref(),
                    &branch,
                    &error,
                    false,
                    now,
                )?;
                return Ok(EmptyWorkerCleanupOutcome::Failed {
                    branch,
                    worktree_path,
                    error,
                    trail_path,
                });
            }
        };

        let wt_exists = worktree_path.as_ref().is_some_and(|p| p.exists());
        if !wt_exists && branch_head.is_none() {
            if let Some(rec) = &record {
                if rec.repo_root.exists() {
                    let _ = git(&rec.repo_root, &["worktree", "prune"], LOCAL).await;
                }
                self.store.remove(&rec.id)?;
            }
            return Ok(EmptyWorkerCleanupOutcome::AlreadyAbsent { branch });
        }

        // Safety check 1: worktree must be clean before anything is removed.
        if wt_exists && let Some(wt_path) = worktree_path.as_deref() {
            match git(
                wt_path,
                &["status", "--porcelain", "--untracked-files=normal"],
                LOCAL,
            )
            .await
            {
                Ok(out) if out.ok => {
                    let all_dirty: Vec<String> = out
                        .stdout
                        .lines()
                        .filter(|l| !l.trim().is_empty())
                        .map(str::to_owned)
                        .collect();
                    if !all_dirty.is_empty() {
                        let dirty_count = all_dirty.len();
                        let dirty_entries: Vec<String> =
                            all_dirty.into_iter().take(DIRTY_ENTRIES_MAX).collect();
                        let trail_path = state::append_worktree_event(
                            &self.home,
                            &serde_json::json!({
                                "at": now,
                                "action": "empty_worker_cleanup_kept_dirty",
                                "id": record.as_ref().map(|r| r.id.as_str()),
                                "repo_root": req.repo_root,
                                "path": wt_path,
                                "branch": branch,
                                "dirty_count": dirty_count,
                                "dirty_entries": dirty_entries,
                                "reason": "refused to remove worker worktree with uncommitted or untracked files",
                            }),
                        )?;
                        if let Some(mut rec) = record {
                            rec.status = WorktreeStatus::DirtySkipped;
                            rec.last_used_at = now;
                            rec.cleanup_note = Some(format!(
                                "dirty worker worktree left intact ({dirty_count} entries); see {}",
                                trail_path.display()
                            ));
                            rec.cleanup_attempts = 0;
                            rec.next_cleanup_retry_at = None;
                            rec.last_cleanup_error = None;
                            self.store.upsert(rec)?;
                        }
                        return Ok(EmptyWorkerCleanupOutcome::KeptDirty {
                            branch,
                            worktree_path: wt_path.to_path_buf(),
                            dirty_count,
                            dirty_entries,
                            trail_path,
                        });
                    }
                }
                Ok(out) => {
                    let error = format!("git status failed: {}", out.stderr.trim());
                    let permanent = is_permanent_cleanup_error(&error, wt_path);
                    let trail_path = self.record_empty_worker_failure(
                        record,
                        req.repo_root,
                        Some(wt_path),
                        &branch,
                        &error,
                        permanent,
                        now,
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
                Err(err) => {
                    let error = format!("git status failed: {err:#}");
                    let trail_path = self.record_empty_worker_failure(
                        record,
                        req.repo_root,
                        Some(wt_path),
                        &branch,
                        &error,
                        false,
                        now,
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
            }
        }

        // Safety check 2: branch (or detached HEAD) must have no unpushed commits ahead of
        // origin's default branch / remote refs.
        let commit_to_check = match (&branch_head, wt_exists, worktree_path.as_deref()) {
            (Some(sha), _, _) => Some(sha.clone()),
            (None, true, Some(wt_path)) => {
                match git(
                    wt_path,
                    &["rev-parse", "--verify", "--quiet", "HEAD"],
                    LOCAL,
                )
                .await
                {
                    Ok(out) if out.ok => Some(out.stdout.trim().to_owned()),
                    Ok(out) => {
                        let error = format!(
                            "resolving HEAD in {}: {}",
                            wt_path.display(),
                            out.stderr.trim()
                        );
                        let trail_path = self.record_empty_worker_failure(
                            record,
                            req.repo_root,
                            Some(wt_path),
                            &branch,
                            &error,
                            false,
                            now,
                        )?;
                        return Ok(EmptyWorkerCleanupOutcome::Failed {
                            branch,
                            worktree_path,
                            error,
                            trail_path,
                        });
                    }
                    Err(err) => {
                        let error = format!("resolving HEAD in {}: {err:#}", wt_path.display());
                        let trail_path = self.record_empty_worker_failure(
                            record,
                            req.repo_root,
                            Some(wt_path),
                            &branch,
                            &error,
                            false,
                            now,
                        )?;
                        return Ok(EmptyWorkerCleanupOutcome::Failed {
                            branch,
                            worktree_path,
                            error,
                            trail_path,
                        });
                    }
                }
            }
            (None, _, _) => None,
        };
        if let Some(head_sha) = commit_to_check {
            let base = record.as_ref().map(|r| r.base.as_str()).or(req.base);
            match count_unpushed_worker_commits(req.repo_root, base, &head_sha).await {
                Ok(0) => {}
                Ok(unpushed_commits) => {
                    let trail_path = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "empty_worker_cleanup_kept_unpushed",
                            "id": record.as_ref().map(|r| r.id.as_str()),
                            "repo_root": req.repo_root,
                            "path": worktree_path,
                            "branch": branch,
                            "base": base,
                            "head_sha": head_sha,
                            "unpushed_commits": unpushed_commits,
                            "reason": "refused to remove worker worktree or branch with unpushed commits ahead of origin",
                        }),
                    )?;
                    if let Some(mut rec) = record {
                        rec.status = WorktreeStatus::Kept;
                        rec.last_used_at = now;
                        rec.cleanup_note = Some(format!(
                            "kept worker worktree with {unpushed_commits} unpushed commit(s) (HEAD {head_sha}); see {}",
                            trail_path.display()
                        ));
                        rec.cleanup_attempts = 0;
                        rec.next_cleanup_retry_at = None;
                        rec.last_cleanup_error = None;
                        self.store.upsert(rec)?;
                    }
                    return Ok(EmptyWorkerCleanupOutcome::KeptUnpushed {
                        branch,
                        worktree_path,
                        head_sha,
                        unpushed_commits,
                        trail_path,
                    });
                }
                Err(err) => {
                    let error = format!("checking unpushed commits on {branch}: {err:#}");
                    let trail_path = self.record_empty_worker_failure(
                        record,
                        req.repo_root,
                        worktree_path.as_deref(),
                        &branch,
                        &error,
                        false,
                        now,
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
            }
        }

        // All safety checks passed: remove the worktree (without --force), then delete the
        // local branch so the next worker can reuse `task/<id>` without a timestamp suffix.
        let mut worktree_removed = false;
        if wt_exists && let Some(wt_path) = worktree_path.as_deref() {
            let path_str = wt_path.to_string_lossy().into_owned();
            match git(
                req.repo_root,
                &["worktree", "remove", &path_str],
                WORKTREE_OP,
            )
            .await
            {
                Ok(out) if out.ok => {
                    worktree_removed = true;
                }
                Ok(out) => {
                    let error = format!("git worktree remove failed: {}", out.stderr.trim());
                    let permanent = is_permanent_cleanup_error(&error, wt_path);
                    let trail_path = self.record_empty_worker_failure(
                        record,
                        req.repo_root,
                        Some(wt_path),
                        &branch,
                        &error,
                        permanent,
                        now,
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
                Err(err) => {
                    let error = format!("git worktree remove failed: {err:#}");
                    let trail_path = self.record_empty_worker_failure(
                        record,
                        req.repo_root,
                        Some(wt_path),
                        &branch,
                        &error,
                        false,
                        now,
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
            }
        } else if worktree_path.is_some() || record.is_some() {
            let _ = git(req.repo_root, &["worktree", "prune"], LOCAL).await;
        }

        let mut branch_deleted = false;
        if branch_head.is_some() {
            match git(req.repo_root, &["branch", "-D", "--", &branch], LOCAL).await {
                Ok(out) if out.ok => {
                    branch_deleted = true;
                }
                Ok(out) => {
                    let error = format!("git branch -D {branch} failed: {}", out.stderr.trim());
                    if worktree_removed && let Some(rec) = &record {
                        let _ = self.store.remove(&rec.id);
                    }
                    let trail_path = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "empty_worker_cleanup_failed",
                            "id": record.as_ref().map(|r| r.id.as_str()),
                            "repo_root": req.repo_root,
                            "path": worktree_path,
                            "branch": branch,
                            "worktree_removed": worktree_removed,
                            "error": error,
                        }),
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
                Err(err) => {
                    let error = format!("git branch -D {branch} failed: {err:#}");
                    if worktree_removed && let Some(rec) = &record {
                        let _ = self.store.remove(&rec.id);
                    }
                    let trail_path = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "empty_worker_cleanup_failed",
                            "id": record.as_ref().map(|r| r.id.as_str()),
                            "repo_root": req.repo_root,
                            "path": worktree_path,
                            "branch": branch,
                            "worktree_removed": worktree_removed,
                            "error": error,
                        }),
                    )?;
                    return Ok(EmptyWorkerCleanupOutcome::Failed {
                        branch,
                        worktree_path,
                        error,
                        trail_path,
                    });
                }
            }
        }

        if let Some(rec) = &record {
            self.store.remove(&rec.id)?;
        }
        let _ = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "empty_worker_worktree_removed",
                "id": record.as_ref().map(|r| r.id.as_str()),
                "repo_root": req.repo_root,
                "path": worktree_path,
                "branch": branch,
                "worktree_removed": worktree_removed,
                "branch_deleted": branch_deleted,
            }),
        );
        Ok(EmptyWorkerCleanupOutcome::Removed {
            branch,
            worktree_path,
            worktree_removed,
            branch_deleted,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn record_empty_worker_failure(
        &self,
        record: Option<WorktreeRecord>,
        repo_root: &Path,
        worktree_path: Option<&Path>,
        branch: &str,
        error: &str,
        permanent: bool,
        now: Timestamp,
    ) -> Result<PathBuf> {
        let trail_path = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "empty_worker_cleanup_failed",
                "id": record.as_ref().map(|r| r.id.as_str()),
                "repo_root": repo_root,
                "path": worktree_path,
                "branch": branch,
                "error": error,
                "permanent": permanent,
            }),
        )?;
        if let Some(rec) = record {
            let _ = self.record_cleanup_error(rec, error.to_owned(), permanent, now);
        }
        Ok(trail_path)
    }

    /// Root directory for per-task and per-repo baseline CoW build caches
    /// (`$BOARD_HOME/worktrees/.build-cache`).
    pub fn build_cache_root(&self) -> PathBuf {
        self.root.join(BUILD_CACHE_DIR_NAME)
    }

    fn task_build_cache_slot(&self, repo_slug: &str, task_id: &TaskId) -> PathBuf {
        self.build_cache_root()
            .join(safe_segment(repo_slug))
            .join(safe_segment(task_id.as_str()))
    }

    /// Rolling per-repo baseline cache slot
    /// (`$BOARD_HOME/worktrees/.build-cache/<repo>/_baseline`).
    pub fn baseline_build_cache_slot(&self, repo_slug: &str) -> PathBuf {
        self.build_cache_root()
            .join(safe_segment(repo_slug))
            .join(BUILD_CACHE_BASELINE_SLOT)
    }

    fn build_cache_staging_dir(&self) -> PathBuf {
        self.build_cache_root().join(BUILD_CACHE_STAGING_DIR)
    }

    fn is_inside_build_cache(&self, path: &Path) -> bool {
        let root = self.build_cache_root();
        if path.starts_with(&root) {
            return true;
        }
        if let (Ok(canon_root), Ok(canon_path)) =
            (std::fs::canonicalize(&root), std::fs::canonicalize(path))
        {
            return canon_path.starts_with(&canon_root);
        }
        false
    }

    /// Returns `true` when `worktree_path` has an empty `git status --porcelain` (clean
    /// working tree with no uncommitted, staged, or untracked non-ignored files).
    pub async fn worktree_is_git_clean(&self, worktree_path: &Path) -> bool {
        matches!(
            git(worktree_path, &["status", "--porcelain"], LOCAL).await,
            Ok(out) if out.ok && out.stdout.trim().is_empty()
        )
    }

    /// Returns a [`BuildCacheCandidate`] pointing to a task's stashed `target/` build cache
    /// when present and readable.
    pub fn task_build_cache_candidate(
        &self,
        repo_slug: &str,
        task_id: &TaskId,
    ) -> Option<BuildCacheCandidate> {
        let slot = self.task_build_cache_slot(repo_slug, task_id);
        let target_dir = slot.join("target");
        let meta_raw = std::fs::read_to_string(slot.join("meta.json")).ok()?;
        let meta: BuildCacheMeta = serde_json::from_str(&meta_raw).ok()?;
        let target_meta = std::fs::symlink_metadata(&target_dir).ok()?;
        if !target_meta.file_type().is_dir() {
            return None;
        }
        Some(BuildCacheCandidate {
            target_dir,
            source_label: format!(
                "stashed {} cache ({})",
                meta.source_kind, meta.source_run_id
            ),
            updated_at: meta.updated_at,
        })
    }

    /// Returns a [`BuildCacheCandidate`] pointing to the rolling per-repo `_baseline/target`
    /// build cache when present and readable.
    pub fn baseline_build_cache_candidate(&self, repo_slug: &str) -> Option<BuildCacheCandidate> {
        let slot = self.baseline_build_cache_slot(repo_slug);
        let target_dir = slot.join("target");
        let meta_raw = std::fs::read_to_string(slot.join("meta.json")).ok()?;
        let meta: BuildCacheMeta = serde_json::from_str(&meta_raw).ok()?;
        let target_meta = std::fs::symlink_metadata(&target_dir).ok()?;
        if !target_meta.file_type().is_dir() {
            return None;
        }
        Some(BuildCacheCandidate {
            target_dir,
            source_label: format!(
                "baseline {} cache ({})",
                meta.source_kind, meta.source_run_id
            ),
            updated_at: meta.updated_at,
        })
    }

    /// Returns the newest non-expired per-task stashed [`BuildCacheCandidate`] under
    /// `.build-cache/<repo>/` (excluding `_baseline`), if any exists.
    pub fn newest_stashed_build_cache_candidate(
        &self,
        repo_slug: &str,
        now: Timestamp,
    ) -> Option<BuildCacheCandidate> {
        let ttl = self.build_cache_policy().ttl;
        if ttl <= TimeDelta::zero() {
            return None;
        }
        let repo_dir = self.build_cache_root().join(safe_segment(repo_slug));
        let rd = std::fs::read_dir(&repo_dir).ok()?;
        let mut best: Option<BuildCacheCandidate> = None;
        for entry in rd.flatten() {
            if entry.file_name() == OsStr::new(BUILD_CACHE_BASELINE_SLOT) {
                continue;
            }
            let slot = entry.path();
            if !entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let target_dir = slot.join("target");
            let Ok(meta_raw) = std::fs::read_to_string(slot.join("meta.json")) else {
                continue;
            };
            let Ok(meta) = serde_json::from_str::<BuildCacheMeta>(&meta_raw) else {
                continue;
            };
            if now - meta.updated_at >= ttl {
                continue;
            }
            let Ok(target_meta) = std::fs::symlink_metadata(&target_dir) else {
                continue;
            };
            if !target_meta.file_type().is_dir() {
                continue;
            }
            let cand = BuildCacheCandidate {
                target_dir,
                source_label: format!(
                    "stashed {} cache ({})",
                    meta.source_kind, meta.source_run_id
                ),
                updated_at: meta.updated_at,
            };
            let replace = best.as_ref().is_none_or(|cur| {
                cand.updated_at > cur.updated_at
                    || (cand.updated_at == cur.updated_at && cand.target_dir > cur.target_dir)
            });
            if replace {
                best = Some(cand);
            }
        }
        best
    }

    /// CoW-clones `<worktree_path>/target` into `$BOARD_HOME/worktrees/.build-cache/<repo>/<task>/target`
    /// before an ended worker or review worktree is removed, so a subsequent review or re-review
    /// can still seed its own isolated CoW clone even after worktree cleanup.
    ///
    /// Never copies source files (only `target/`), never shares a mutable `target/`, skips
    /// actively locked Cargo builds, and refuses to perform a physical byte copy when the
    /// filesystem does not support CoW.
    pub async fn stash_build_cache(
        &self,
        repo_slug: &str,
        task_id: &TaskId,
        worktree_path: &Path,
        source_kind: &str,
        source_run_id: &str,
        now: Timestamp,
    ) -> Result<BuildCacheStashOutcome> {
        let policy = self.build_cache_policy();
        if policy.max_per_repo == 0 || policy.ttl <= TimeDelta::zero() {
            return Ok(BuildCacheStashOutcome::Skipped {
                reason: "per-task build cache disabled by policy".to_owned(),
            });
        }
        let src_target = worktree_path.join("target");
        match tokio::fs::symlink_metadata(&src_target).await {
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => return Ok(BuildCacheStashOutcome::NoTarget),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(BuildCacheStashOutcome::NoTarget);
            }
            Err(err) => {
                return Ok(BuildCacheStashOutcome::Failed {
                    error: format!("inspecting {}: {err}", src_target.display()),
                });
            }
        }
        if !dir_is_non_empty(&src_target).await {
            return Ok(BuildCacheStashOutcome::NoTarget);
        }
        let _cargo_lock = match try_lock_cargo_target(&src_target) {
            Ok(guard) => guard,
            Err(reason) => {
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_stash_skipped",
                        "task_id": task_id,
                        "repo_slug": repo_slug,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "reason": reason,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Skipped { reason });
            }
        };

        let slot = self.task_build_cache_slot(repo_slug, task_id);
        let staging_dir = self.build_cache_staging_dir();
        let seq = COW_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let staged_name = format!("stash-{pid}-{seq}");
        let meta_tmp_name = format!("meta-stash-{pid}-{seq}.json");
        let _staging_guard = ActiveStagingGuard::register(
            &self.active_build_cache_staging,
            [staged_name.clone(), meta_tmp_name.clone()],
        );
        tokio::fs::create_dir_all(&staging_dir)
            .await
            .with_context(|| {
                format!("creating build cache staging dir {}", staging_dir.display())
            })?;

        let staged = staging_dir.join(&staged_name);
        let outcome = self.clone_dir(&src_target, &staged).await;
        drop(_cargo_lock);
        match outcome {
            CowCloneOutcome::Cloned => {}
            CowCloneOutcome::SourceMissing | CowCloneOutcome::SourceEmpty => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                return Ok(BuildCacheStashOutcome::NoTarget);
            }
            CowCloneOutcome::Unsupported { reason } => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_stash_skipped",
                        "task_id": task_id,
                        "repo_slug": repo_slug,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "reason": reason,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Unsupported { reason });
            }
            CowCloneOutcome::SkippedInvalidSource { reason } => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                return Ok(BuildCacheStashOutcome::Failed { error: reason });
            }
            CowCloneOutcome::DestinationExists => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                return Ok(BuildCacheStashOutcome::Failed {
                    error: format!("staging path {} unexpectedly existed", staged.display()),
                });
            }
            CowCloneOutcome::Failed { error } => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_stash_failed",
                        "task_id": task_id,
                        "repo_slug": repo_slug,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "error": error,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Failed { error });
            }
        }

        let live_target = slot.join("target");
        let old_target = slot.join(format!(".target.old-{pid}-{seq}"));
        let meta = BuildCacheMeta {
            task_id: Some(task_id.clone()),
            repo_slug: repo_slug.to_owned(),
            source_kind: source_kind.to_owned(),
            source_run_id: source_run_id.to_owned(),
            updated_at: now,
        };
        let meta_tmp = staging_dir.join(&meta_tmp_name);
        let meta_bytes = serde_json::to_vec_pretty(&meta)?;
        if let Err(err) = tokio::fs::write(&meta_tmp, meta_bytes).await {
            let _ = tokio::fs::remove_dir_all(&staged).await;
            let _ = tokio::fs::remove_file(&meta_tmp).await;
            return Err(err).with_context(|| format!("writing {}", meta_tmp.display()));
        }

        {
            let _write_guard = self.build_cache_lock.write().await;
            if let Err(err) = tokio::fs::create_dir_all(&slot).await {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = tokio::fs::remove_file(&meta_tmp).await;
                return Err(err)
                    .with_context(|| format!("creating build cache slot {}", slot.display()));
            }
            let moved_old = if tokio::fs::symlink_metadata(&live_target).await.is_ok() {
                match tokio::fs::rename(&live_target, &old_target).await {
                    Ok(()) => true,
                    Err(err) => {
                        let _ = tokio::fs::remove_dir_all(&staged).await;
                        let _ = tokio::fs::remove_file(&meta_tmp).await;
                        let error = format!(
                            "moving previous cache {} aside: {err}",
                            live_target.display()
                        );
                        return Ok(BuildCacheStashOutcome::Failed { error });
                    }
                }
            } else {
                false
            };

            if let Err(err) = tokio::fs::rename(&staged, &live_target).await {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = tokio::fs::remove_file(&meta_tmp).await;
                if moved_old {
                    let _ = tokio::fs::rename(&old_target, &live_target).await;
                }
                let error = format!("activating stashed cache {}: {err}", live_target.display());
                return Ok(BuildCacheStashOutcome::Failed { error });
            }
            if let Err(err) = tokio::fs::rename(&meta_tmp, slot.join("meta.json")).await {
                let _ = tokio::fs::remove_file(&meta_tmp).await;
                if moved_old {
                    let _ = tokio::fs::remove_dir_all(&old_target).await;
                }
                return Err(err)
                    .with_context(|| format!("activating {}", slot.join("meta.json").display()));
            }
            if moved_old {
                let _ = tokio::fs::remove_dir_all(&old_target).await;
            }
        }
        drop(_staging_guard);

        let _ = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "build_cache_stashed",
                "task_id": task_id,
                "repo_slug": repo_slug,
                "source_kind": source_kind,
                "source_run_id": source_run_id,
                "source_target": src_target,
                "cache_target": live_target,
            }),
        );
        let _ = self.prune_build_cache(now).await;
        Ok(BuildCacheStashOutcome::Stashed {
            cache_target: live_target,
        })
    }

    /// Refreshes the rolling per-repo baseline cache at
    /// `$BOARD_HOME/worktrees/.build-cache/<repo>/_baseline/target` by CoW-cloning `src_target`
    /// into a hidden `.build-cache/.staging/` directory and swapping it in atomically under
    /// `build_cache_lock`.
    ///
    /// Guarantees:
    /// - Only clones a real non-empty directory literally named `target`.
    /// - Skips cleanly when `src_target/.cargo-lock` is exclusively held by an active Cargo
    ///   build so active builds are never corrupted or snapshotted mid-compile.
    /// - Stages outside `<repo>/_baseline` and holds `build_cache_lock` during slot creation,
    ///   atomic swap, and old-directory cleanup so concurrent pruners and seeders never observe
    ///   a half-populated or vanished directory.
    /// - Never falls back to a physical byte copy when CoW is unsupported.
    /// - Records a Trail Rule entry in `$BOARD_HOME/state/worktree-events.jsonl`.
    pub async fn refresh_baseline_build_cache(
        &self,
        repo_slug: &str,
        src_target: &Path,
        source_kind: &str,
        source_run_id: &str,
        task_id: Option<&TaskId>,
        now: Timestamp,
    ) -> Result<BuildCacheStashOutcome> {
        if self.build_cache_policy().ttl <= TimeDelta::zero() {
            return Ok(BuildCacheStashOutcome::Skipped {
                reason: "build cache disabled by policy".to_owned(),
            });
        }
        if src_target.file_name() != Some(OsStr::new("target")) {
            return Ok(BuildCacheStashOutcome::Skipped {
                reason: format!("source {} is not named target", src_target.display()),
            });
        }
        match tokio::fs::symlink_metadata(src_target).await {
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => return Ok(BuildCacheStashOutcome::NoTarget),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(BuildCacheStashOutcome::NoTarget);
            }
            Err(err) => {
                return Ok(BuildCacheStashOutcome::Failed {
                    error: format!("inspecting {}: {err}", src_target.display()),
                });
            }
        }
        if !dir_is_non_empty(src_target).await {
            return Ok(BuildCacheStashOutcome::NoTarget);
        }

        let slot = self.baseline_build_cache_slot(repo_slug);
        let live_target = slot.join("target");
        if same_path_paths(src_target, &live_target) {
            return Ok(BuildCacheStashOutcome::Skipped {
                reason: "source is already the baseline target".to_owned(),
            });
        }

        let _cargo_lock = match try_lock_cargo_target(src_target) {
            Ok(guard) => guard,
            Err(reason) => {
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_skipped",
                        "repo_slug": repo_slug,
                        "task_id": task_id,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "reason": reason,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Skipped { reason });
            }
        };

        let staging_dir = self.build_cache_staging_dir();
        let seq = COW_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let staged_name = format!("baseline-{pid}-{seq}");
        let meta_tmp_name = format!("meta-baseline-{pid}-{seq}.json");
        let _staging_guard = ActiveStagingGuard::register(
            &self.active_build_cache_staging,
            [staged_name.clone(), meta_tmp_name.clone()],
        );
        tokio::fs::create_dir_all(&staging_dir)
            .await
            .with_context(|| {
                format!("creating build cache staging dir {}", staging_dir.display())
            })?;

        let staged = staging_dir.join(&staged_name);
        let outcome = {
            let _read_guard = if self.is_inside_build_cache(src_target) {
                Some(self.build_cache_lock.read().await)
            } else {
                None
            };
            self.clone_dir(src_target, &staged).await
        };
        drop(_cargo_lock);

        match outcome {
            CowCloneOutcome::Cloned => {}
            CowCloneOutcome::SourceMissing | CowCloneOutcome::SourceEmpty => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                return Ok(BuildCacheStashOutcome::NoTarget);
            }
            CowCloneOutcome::Unsupported { reason } => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_skipped",
                        "repo_slug": repo_slug,
                        "task_id": task_id,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "reason": reason,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Unsupported { reason });
            }
            CowCloneOutcome::SkippedInvalidSource { reason } => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_skipped",
                        "repo_slug": repo_slug,
                        "task_id": task_id,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "reason": reason,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Skipped { reason });
            }
            CowCloneOutcome::DestinationExists => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let error = format!("staging path {} unexpectedly existed", staged.display());
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_failed",
                        "repo_slug": repo_slug,
                        "task_id": task_id,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "error": error,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Failed { error });
            }
            CowCloneOutcome::Failed { error } => {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_failed",
                        "repo_slug": repo_slug,
                        "task_id": task_id,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "error": error,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Failed { error });
            }
        }

        let old_target = slot.join(format!(".target.old-{pid}-{seq}"));
        let meta = BuildCacheMeta {
            task_id: task_id.cloned(),
            repo_slug: repo_slug.to_owned(),
            source_kind: source_kind.to_owned(),
            source_run_id: source_run_id.to_owned(),
            updated_at: now,
        };
        let meta_tmp = staging_dir.join(&meta_tmp_name);
        let meta_bytes = serde_json::to_vec_pretty(&meta)?;
        if let Err(err) = tokio::fs::write(&meta_tmp, meta_bytes).await {
            let _ = tokio::fs::remove_dir_all(&staged).await;
            let _ = tokio::fs::remove_file(&meta_tmp).await;
            return Err(err).with_context(|| format!("writing {}", meta_tmp.display()));
        }

        {
            let _write_guard = self.build_cache_lock.write().await;
            if let Err(err) = tokio::fs::create_dir_all(&slot).await {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = tokio::fs::remove_file(&meta_tmp).await;
                return Err(err).with_context(|| {
                    format!("creating baseline build cache slot {}", slot.display())
                });
            }
            let moved_old = if tokio::fs::symlink_metadata(&live_target).await.is_ok() {
                match tokio::fs::rename(&live_target, &old_target).await {
                    Ok(()) => true,
                    Err(err) => {
                        let _ = tokio::fs::remove_dir_all(&staged).await;
                        let _ = tokio::fs::remove_file(&meta_tmp).await;
                        let error = format!(
                            "moving previous baseline {} aside: {err}",
                            live_target.display()
                        );
                        let _ = state::append_worktree_event(
                            &self.home,
                            &serde_json::json!({
                                "at": now,
                                "action": "build_cache_baseline_failed",
                                "repo_slug": repo_slug,
                                "task_id": task_id,
                                "source_kind": source_kind,
                                "source_run_id": source_run_id,
                                "source_target": src_target,
                                "error": error,
                            }),
                        );
                        return Ok(BuildCacheStashOutcome::Failed { error });
                    }
                }
            } else {
                false
            };

            if let Err(err) = tokio::fs::rename(&staged, &live_target).await {
                let _ = tokio::fs::remove_dir_all(&staged).await;
                let _ = tokio::fs::remove_file(&meta_tmp).await;
                if moved_old {
                    let _ = tokio::fs::rename(&old_target, &live_target).await;
                }
                let error = format!("activating baseline cache {}: {err}", live_target.display());
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "build_cache_baseline_failed",
                        "repo_slug": repo_slug,
                        "task_id": task_id,
                        "source_kind": source_kind,
                        "source_run_id": source_run_id,
                        "source_target": src_target,
                        "error": error,
                    }),
                );
                return Ok(BuildCacheStashOutcome::Failed { error });
            }
            if let Err(err) = tokio::fs::rename(&meta_tmp, slot.join("meta.json")).await {
                let _ = tokio::fs::remove_file(&meta_tmp).await;
                if moved_old {
                    let _ = tokio::fs::remove_dir_all(&old_target).await;
                }
                return Err(err)
                    .with_context(|| format!("activating {}", slot.join("meta.json").display()));
            }
            if moved_old {
                let _ = tokio::fs::remove_dir_all(&old_target).await;
            }
        }
        drop(_staging_guard);

        let _ = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "build_cache_baseline_refreshed",
                "repo_slug": repo_slug,
                "task_id": task_id,
                "source_kind": source_kind,
                "source_run_id": source_run_id,
                "source_target": src_target,
                "cache_target": live_target,
            }),
        );
        let _ = self.prune_build_cache(now).await;
        Ok(BuildCacheStashOutcome::Stashed {
            cache_target: live_target,
        })
    }

    /// Seeds `<dst_worktree>/target` for a fresh worker worktree by CoW-cloning the first valid
    /// candidate `target/` directory in `candidates` (typically the task's own stashed cache on
    /// retry or the rolling per-repo `_baseline/target` cache).
    ///
    /// Guarantees:
    /// - Only seeds when `<dst_worktree>/target` is absent and ignored by git (`git check-ignore`),
    ///   so fresh worker worktrees stay clean.
    /// - Only clones a directory literally named `target` (never source files) and skips
    ///   sources currently locked by an active Cargo build (`.cargo-lock`).
    /// - Never clones from `dst_worktree` itself and never shares a mutable `target/`.
    /// - Never falls back to a physical byte copy when CoW is unsupported.
    /// - Records Trail Rule events in `$BOARD_HOME/state/worktree-events.jsonl`.
    pub async fn seed_worker_target(
        &self,
        dst_worktree: &Path,
        candidates: &[BuildCacheCandidate],
        now: Timestamp,
    ) -> Result<BuildCacheSeedOutcome> {
        let dst_target = dst_worktree.join("target");
        if tokio::fs::symlink_metadata(&dst_target).await.is_ok() {
            return Ok(BuildCacheSeedOutcome::NotSeeded {
                reason: format!("destination {} already exists", dst_target.display()),
            });
        }
        let ignored = matches!(
            git(dst_worktree, &["check-ignore", "-q", "--", "target/"], LOCAL).await,
            Ok(out) if out.ok
        );
        if !ignored {
            let reason = "target/ is not ignored by git".to_owned();
            let _ = state::append_worktree_event(
                &self.home,
                &serde_json::json!({
                    "at": now,
                    "action": "build_cache_seed_skipped",
                    "role": "worker",
                    "dst_worktree": dst_worktree,
                    "reason": reason,
                }),
            );
            return Ok(BuildCacheSeedOutcome::NotSeeded { reason });
        }

        let canon_dst = std::fs::canonicalize(dst_worktree).ok();
        let mut last_reason = "no baseline or prior target/ directory available".to_owned();

        for candidate in candidates {
            if candidate.target_dir.file_name() != Some(OsStr::new("target")) {
                continue;
            }
            let Some(parent) = candidate.target_dir.parent() else {
                continue;
            };
            let canon_parent = std::fs::canonicalize(parent).ok();
            if same_path(
                parent,
                dst_worktree,
                canon_parent.as_deref(),
                canon_dst.as_deref(),
            ) {
                continue;
            }
            let _cargo_lock = match try_lock_cargo_target(&candidate.target_dir) {
                Ok(guard) => guard,
                Err(reason) => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seed_skipped",
                            "role": "worker",
                            "dst_worktree": dst_worktree,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "reason": reason,
                        }),
                    );
                    last_reason = reason;
                    continue;
                }
            };
            let outcome = {
                let _read_guard = if self.is_inside_build_cache(&candidate.target_dir) {
                    Some(self.build_cache_lock.read().await)
                } else {
                    None
                };
                self.clone_dir(&candidate.target_dir, &dst_target).await
            };
            drop(_cargo_lock);
            match outcome {
                CowCloneOutcome::Cloned => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seeded",
                            "role": "worker",
                            "dst_worktree": dst_worktree,
                            "dst_target": dst_target,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "source_updated_at": candidate.updated_at,
                        }),
                    );
                    return Ok(BuildCacheSeedOutcome::Seeded {
                        source_target: candidate.target_dir.clone(),
                        source_label: candidate.source_label.clone(),
                    });
                }
                CowCloneOutcome::SourceMissing | CowCloneOutcome::SourceEmpty => {
                    continue;
                }
                CowCloneOutcome::DestinationExists => {
                    return Ok(BuildCacheSeedOutcome::NotSeeded {
                        reason: format!("destination {} already exists", dst_target.display()),
                    });
                }
                CowCloneOutcome::SkippedInvalidSource { reason } => {
                    last_reason = reason;
                    continue;
                }
                CowCloneOutcome::Unsupported { reason } => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seed_skipped",
                            "role": "worker",
                            "dst_worktree": dst_worktree,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "reason": reason,
                        }),
                    );
                    last_reason = reason;
                    continue;
                }
                CowCloneOutcome::Failed { error } => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seed_failed",
                            "role": "worker",
                            "dst_worktree": dst_worktree,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "error": error,
                        }),
                    );
                    last_reason = error;
                    continue;
                }
            }
        }

        Ok(BuildCacheSeedOutcome::NotSeeded {
            reason: last_reason,
        })
    }

    /// Seeds `<dst_worktree>/target` by CoW-cloning the first valid candidate `target/`
    /// directory in `candidates` (which callers order newest-first).
    ///
    /// Guarantees:
    /// - Only clones a directory literally named `target` (never source files).
    /// - Never clones from `dst_worktree` itself or from the shared `repo_root`.
    /// - Never shares a mutable `target/` across worktrees.
    /// - Falls back cleanly (`BuildCacheSeedOutcome::NotSeeded`) with zero partial files when
    ///   no candidate exists or CoW cloning is unsupported.
    pub async fn seed_review_target(
        &self,
        dst_worktree: &Path,
        repo_root: &Path,
        candidates: &[BuildCacheCandidate],
        now: Timestamp,
    ) -> Result<BuildCacheSeedOutcome> {
        let dst_target = dst_worktree.join("target");
        if tokio::fs::symlink_metadata(&dst_target).await.is_ok() {
            return Ok(BuildCacheSeedOutcome::NotSeeded {
                reason: format!("destination {} already exists", dst_target.display()),
            });
        }
        let canon_dst = std::fs::canonicalize(dst_worktree).ok();
        let canon_repo = std::fs::canonicalize(repo_root).ok();
        let mut last_reason = "no prior worker or review target/ directory available".to_owned();

        for candidate in candidates {
            if candidate.target_dir.file_name() != Some(OsStr::new("target")) {
                continue;
            }
            let Some(parent) = candidate.target_dir.parent() else {
                continue;
            };
            let canon_parent = std::fs::canonicalize(parent).ok();
            if same_path(
                parent,
                dst_worktree,
                canon_parent.as_deref(),
                canon_dst.as_deref(),
            ) || same_path(
                parent,
                repo_root,
                canon_parent.as_deref(),
                canon_repo.as_deref(),
            ) {
                continue;
            }
            let _cargo_lock = match try_lock_cargo_target(&candidate.target_dir) {
                Ok(guard) => guard,
                Err(reason) => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seed_skipped",
                            "role": "review",
                            "dst_worktree": dst_worktree,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "reason": reason,
                        }),
                    );
                    last_reason = reason;
                    continue;
                }
            };
            let outcome = {
                let _read_guard = if self.is_inside_build_cache(&candidate.target_dir) {
                    Some(self.build_cache_lock.read().await)
                } else {
                    None
                };
                self.clone_dir(&candidate.target_dir, &dst_target).await
            };
            drop(_cargo_lock);
            match outcome {
                CowCloneOutcome::Cloned => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seeded",
                            "role": "review",
                            "dst_worktree": dst_worktree,
                            "dst_target": dst_target,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "source_updated_at": candidate.updated_at,
                        }),
                    );
                    return Ok(BuildCacheSeedOutcome::Seeded {
                        source_target: candidate.target_dir.clone(),
                        source_label: candidate.source_label.clone(),
                    });
                }
                CowCloneOutcome::SourceMissing | CowCloneOutcome::SourceEmpty => {
                    continue;
                }
                CowCloneOutcome::DestinationExists => {
                    return Ok(BuildCacheSeedOutcome::NotSeeded {
                        reason: format!("destination {} already exists", dst_target.display()),
                    });
                }
                CowCloneOutcome::SkippedInvalidSource { reason } => {
                    last_reason = reason;
                    continue;
                }
                CowCloneOutcome::Unsupported { reason } => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seed_skipped",
                            "role": "review",
                            "dst_worktree": dst_worktree,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "reason": reason,
                        }),
                    );
                    last_reason = reason;
                    continue;
                }
                CowCloneOutcome::Failed { error } => {
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "build_cache_seed_failed",
                            "role": "review",
                            "dst_worktree": dst_worktree,
                            "source_target": candidate.target_dir,
                            "source_label": candidate.source_label,
                            "error": error,
                        }),
                    );
                    last_reason = error;
                    continue;
                }
            }
        }

        Ok(BuildCacheSeedOutcome::NotSeeded {
            reason: last_reason,
        })
    }

    /// Removes a task's stashed build-cache slot (e.g. once the task finishes), leaving the
    /// per-repo `_baseline` slot intact.
    pub async fn remove_task_build_cache(&self, repo_slug: &str, task_id: &TaskId) -> Result<bool> {
        let _write_guard = self.build_cache_lock.write().await;
        let slot = self.task_build_cache_slot(repo_slug, task_id);
        match tokio::fs::remove_dir_all(&slot).await {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err).with_context(|| format!("removing {}", slot.display())),
        }
    }

    /// Lists all stashed per-task build-cache slots currently on disk under
    /// `$BOARD_HOME/worktrees/.build-cache/<repo>/<task>` (excluding `.staging` and `_baseline`),
    /// ordered newest-first by `meta.updated_at`.
    pub async fn list_stashed_task_slots(&self) -> Result<Vec<(String, TaskId)>> {
        let _read_guard = self.build_cache_lock.read().await;
        let root = self.build_cache_root();
        let mut repos = match tokio::fs::read_dir(&root).await {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err).with_context(|| format!("reading {}", root.display())),
        };
        let mut found: Vec<(Timestamp, String, TaskId)> = Vec::new();
        while let Some(repo_entry) = repos.next_entry().await? {
            if !repo_entry.file_type().await?.is_dir() {
                continue;
            }
            if repo_entry.file_name() == OsStr::new(BUILD_CACHE_STAGING_DIR) {
                continue;
            }
            let Ok(mut slots) = tokio::fs::read_dir(repo_entry.path()).await else {
                continue;
            };
            while let Some(slot_entry) = slots.next_entry().await? {
                if !slot_entry.file_type().await?.is_dir() {
                    continue;
                }
                if slot_entry.file_name() == OsStr::new(BUILD_CACHE_BASELINE_SLOT) {
                    continue;
                }
                let meta_path = slot_entry.path().join("meta.json");
                let Ok(raw) = tokio::fs::read_to_string(&meta_path).await else {
                    continue;
                };
                let Ok(meta) = serde_json::from_str::<BuildCacheMeta>(&raw) else {
                    continue;
                };
                if let Some(task_id) = meta.task_id {
                    found.push((meta.updated_at, meta.repo_slug, task_id));
                }
            }
        }
        found.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });
        Ok(found
            .into_iter()
            .map(|(_, repo_slug, task_id)| (repo_slug, task_id))
            .collect())
    }

    /// Evicts expired build-cache entries (older than the active [`BuildCachePolicy::ttl`],
    /// including expired or malformed `_baseline` slots) and enforces
    /// [`BuildCachePolicy::max_per_repo`] newest per-task entries per repository slug (in
    /// addition to at most one `_baseline` slot per repo).
    pub async fn prune_build_cache(&self, now: Timestamp) -> Result<usize> {
        let policy = self.build_cache_policy();
        let _write_guard = self.build_cache_lock.write().await;
        let root = self.build_cache_root();
        let mut repos = match tokio::fs::read_dir(&root).await {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(err).with_context(|| format!("reading {}", root.display())),
        };
        let mut removed = 0usize;
        while let Some(repo_entry) = repos.next_entry().await? {
            let repo_dir = repo_entry.path();
            if !repo_entry.file_type().await?.is_dir() {
                continue;
            }
            if repo_entry.file_name() == OsStr::new(BUILD_CACHE_STAGING_DIR) {
                if let Ok(mut staging_entries) = tokio::fs::read_dir(&repo_dir).await {
                    while let Some(entry) = staging_entries.next_entry().await? {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        // Check `active_build_cache_staging` AFTER observing the entry on disk:
                        // writers always register names before creating paths and drop the guard
                        // only after renaming or deleting them, so an entry missing from the set
                        // here is guaranteed to be an orphaned leftover.
                        let is_active = self
                            .active_build_cache_staging
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .contains(&name);
                        if is_active {
                            continue;
                        }
                        let is_dir = match entry.file_type().await {
                            Ok(ft) => ft.is_dir(),
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(err) => return Err(err.into()),
                        };
                        let path = entry.path();
                        let remove_res = if is_dir {
                            tokio::fs::remove_dir_all(&path).await
                        } else {
                            tokio::fs::remove_file(&path).await
                        };
                        if remove_res.is_ok() {
                            removed += 1;
                        }
                    }
                }
                continue;
            }
            let repo_slug = repo_entry.file_name().to_string_lossy().into_owned();
            let mut entries = tokio::fs::read_dir(&repo_dir).await?;
            let mut live: Vec<(Timestamp, PathBuf)> = Vec::new();
            while let Some(slot_entry) = entries.next_entry().await? {
                let slot_path = slot_entry.path();
                if !slot_entry.file_type().await?.is_dir() {
                    continue;
                }
                let is_baseline = slot_entry.file_name() == OsStr::new(BUILD_CACHE_BASELINE_SLOT);
                let meta_path = slot_path.join("meta.json");
                let target_ok = tokio::fs::symlink_metadata(slot_path.join("target"))
                    .await
                    .is_ok_and(|m| m.file_type().is_dir());
                let parsed = if target_ok {
                    tokio::fs::read_to_string(&meta_path)
                        .await
                        .ok()
                        .and_then(|raw| serde_json::from_str::<BuildCacheMeta>(&raw).ok())
                } else {
                    None
                };
                let Some(meta) = parsed else {
                    if tokio::fs::remove_dir_all(&slot_path).await.is_ok() {
                        removed += 1;
                        if is_baseline {
                            let _ = state::append_worktree_event(
                                &self.home,
                                &serde_json::json!({
                                    "at": now,
                                    "action": "build_cache_baseline_pruned",
                                    "repo_slug": repo_slug,
                                    "slot": slot_path,
                                    "reason": "invalid_or_missing_target",
                                }),
                            );
                        }
                    }
                    continue;
                };
                if policy.ttl <= TimeDelta::zero() || now - meta.updated_at >= policy.ttl {
                    if tokio::fs::remove_dir_all(&slot_path).await.is_ok() {
                        removed += 1;
                        if is_baseline {
                            let _ = state::append_worktree_event(
                                &self.home,
                                &serde_json::json!({
                                    "at": now,
                                    "action": "build_cache_baseline_pruned",
                                    "repo_slug": repo_slug,
                                    "slot": slot_path,
                                    "reason": "ttl_expired",
                                }),
                            );
                        }
                    }
                } else if !is_baseline {
                    live.push((meta.updated_at, slot_path));
                }
            }
            if live.len() > policy.max_per_repo {
                live.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
                for (_, stale_path) in live.into_iter().skip(policy.max_per_repo) {
                    if tokio::fs::remove_dir_all(&stale_path).await.is_ok() {
                        removed += 1;
                    }
                }
            }
        }
        Ok(removed)
    }

    async fn clone_dir(&self, src: &Path, dst: &Path) -> CowCloneOutcome {
        let outcome = cow_clone_dir(src, dst).await;
        #[cfg(test)]
        let outcome = if self.cloner == BuildCacheCloner::TestCopyIfUnsupported
            && matches!(outcome, CowCloneOutcome::Unsupported { .. })
        {
            test_plain_copy_dir(src, dst).await
        } else {
            outcome
        };
        #[cfg(test)]
        if let Some(ref pause) = self.clone_pause {
            pause.entered.notify_one();
            pause.resume.notified().await;
        }
        outcome
    }

    fn resolve_bun_bin(&self) -> Option<PathBuf> {
        #[cfg(test)]
        if let Some(ref override_bin) = self.bun_bin {
            return override_bin.clone();
        }
        locate_bun()
    }

    fn resolve_orca_setup_timeout(&self) -> Duration {
        #[cfg(test)]
        if let Some(timeout) = self.orca_setup_timeout {
            return timeout;
        }
        ORCA_SETUP_TIMEOUT
    }

    /// Records a Trail Rule skip entry when a review worktree skips `orca.yaml` setup while
    /// the repo is opted in or an `orca.yaml` file is present (never reading or parsing the
    /// untrusted worktree file).
    async fn record_orca_setup_skipped_review(
        &self,
        repo_root: &Path,
        repo_key: Option<&str>,
        worktree: &Path,
        now: Timestamp,
    ) -> OrcaSetupOutcome {
        let opted_in = self.orca_setup_policy().is_opted_in(repo_key, repo_root);
        let has_config = opted_in
            || tokio::fs::symlink_metadata(repo_root.join("orca.yaml"))
                .await
                .is_ok()
            || tokio::fs::symlink_metadata(worktree.join("orca.yaml"))
                .await
                .is_ok();
        if has_config {
            self.record_orca_setup_skipped(repo_root, repo_key, worktree, "review_worktree", now);
        }
        OrcaSetupOutcome::SkippedReview
    }

    /// Best-effort execution of an explicitly opted-in repository's trusted `orca.yaml`
    /// `scripts.setup` hook (or configured allowlist command) inside a freshly created
    /// non-review daemon worktree.
    ///
    /// Security guarantees:
    /// - Disabled by default: skips without reading or executing anything unless `repo_key` /
    ///   `repo_root` is explicitly opted in via [`OrcaSetupPolicy`] (`[orca_setup]`).
    /// - Never reads `orca.yaml` from `worktree` (the untrusted checkout); reads only
    ///   `repo_root/orca.yaml` (regular file inside canonical `repo_root`) or the configured
    ///   `[orca_setup.scripts]` allowlist entry.
    /// - When reading from `repo_root/orca.yaml`, accepts only direct invocations of a regular
    ///   script file verified strictly inside canonical `repo_root` (never inside `worktree`)
    ///   and spawns the interpreter/script directly without `/bin/sh -c`.
    /// - Runs with `current_dir(worktree)`, `ORCA_ROOT_PATH` (`repo_root`), `ORCA_WORKTREE_PATH`
    ///   (`worktree`), `CI=1`, and ambient `GIT_*`, `BASH_ENV`, `ENV`, `CDPATH` cleared.
    /// - Enforces a bounded timeout (`ORCA_SETUP_TIMEOUT`) and terminates the entire process
    ///   group on timeout so child processes cannot leak.
    /// - Never fails worktree creation on parse/validation error, non-zero exit, or timeout;
    ///   logs a warning and records a Trail Rule entry in
    ///   `$BOARD_HOME/state/worktree-events.jsonl`.
    pub async fn run_orca_setup(
        &self,
        repo_root: &Path,
        repo_key: Option<&str>,
        worktree: &Path,
        now: Timestamp,
    ) -> OrcaSetupOutcome {
        let Some(source) = self.orca_setup_policy().resolve(repo_key, repo_root) else {
            let has_config = tokio::fs::symlink_metadata(repo_root.join("orca.yaml"))
                .await
                .is_ok()
                || tokio::fs::symlink_metadata(worktree.join("orca.yaml"))
                    .await
                    .is_ok();
            if has_config {
                self.record_orca_setup_skipped(
                    repo_root,
                    repo_key,
                    worktree,
                    "repo_not_opted_in",
                    now,
                );
            }
            return OrcaSetupOutcome::SkippedNotOptedIn;
        };

        let source_label = source.as_event_str();
        let script = match &source {
            OrcaSetupSource::ConfiguredAllowlist(cmd) => cmd.clone(),
            OrcaSetupSource::TrustedMainCheckout => {
                let config_path = repo_root.join("orca.yaml");
                let meta = match tokio::fs::symlink_metadata(&config_path).await {
                    Ok(meta) => meta,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        if tokio::fs::symlink_metadata(worktree.join("orca.yaml"))
                            .await
                            .is_ok()
                        {
                            self.record_orca_setup_skipped(
                                repo_root,
                                repo_key,
                                worktree,
                                "untrusted_worktree_orca_yaml_ignored",
                                now,
                            );
                        }
                        return OrcaSetupOutcome::Absent;
                    }
                    Err(err) => {
                        let error = format!("inspecting {}: {err}", config_path.display());
                        self.record_orca_setup_failure(
                            repo_root,
                            repo_key,
                            worktree,
                            source_label,
                            None,
                            &error,
                            now,
                        );
                        return OrcaSetupOutcome::Failed {
                            script: None,
                            error,
                        };
                    }
                };
                if !meta.file_type().is_file() {
                    let error = format!("{} is not a regular file", config_path.display());
                    self.record_orca_setup_failure(
                        repo_root,
                        repo_key,
                        worktree,
                        source_label,
                        None,
                        &error,
                        now,
                    );
                    return OrcaSetupOutcome::Failed {
                        script: None,
                        error,
                    };
                }
                if meta.len() > ORCA_YAML_MAX_BYTES {
                    let error = format!(
                        "{} exceeds {} bytes ({} bytes)",
                        config_path.display(),
                        ORCA_YAML_MAX_BYTES,
                        meta.len()
                    );
                    self.record_orca_setup_failure(
                        repo_root,
                        repo_key,
                        worktree,
                        source_label,
                        None,
                        &error,
                        now,
                    );
                    return OrcaSetupOutcome::Failed {
                        script: None,
                        error,
                    };
                }

                if let Err(error) =
                    verify_trusted_main_file(repo_root, worktree, &config_path).await
                {
                    self.record_orca_setup_failure(
                        repo_root,
                        repo_key,
                        worktree,
                        source_label,
                        None,
                        &error,
                        now,
                    );
                    return OrcaSetupOutcome::Failed {
                        script: None,
                        error,
                    };
                }

                let raw = match tokio::fs::read_to_string(&config_path).await {
                    Ok(raw) => raw,
                    Err(err) => {
                        let error = format!("reading {}: {err}", config_path.display());
                        self.record_orca_setup_failure(
                            repo_root,
                            repo_key,
                            worktree,
                            source_label,
                            None,
                            &error,
                            now,
                        );
                        return OrcaSetupOutcome::Failed {
                            script: None,
                            error,
                        };
                    }
                };

                match parse_orca_setup_script(&raw) {
                    Ok(Some(script)) => script,
                    Ok(None) => return OrcaSetupOutcome::Absent,
                    Err(err) => {
                        let error = format!("parsing {}: {err}", config_path.display());
                        self.record_orca_setup_failure(
                            repo_root,
                            repo_key,
                            worktree,
                            source_label,
                            None,
                            &error,
                            now,
                        );
                        return OrcaSetupOutcome::Failed {
                            script: None,
                            error,
                        };
                    }
                }
            }
        };

        let (mut cmd, resolved_script) =
            match build_orca_setup_command(repo_root, worktree, &script, &source).await {
                Ok(built) => built,
                Err(error) => {
                    self.record_orca_setup_failure(
                        repo_root,
                        repo_key,
                        worktree,
                        source_label,
                        Some(&script),
                        &error,
                        now,
                    );
                    return OrcaSetupOutcome::Failed {
                        script: Some(script),
                        error,
                    };
                }
            };

        let timeout = self.resolve_orca_setup_timeout();
        #[cfg(unix)]
        cmd.process_group(0);
        cmd.current_dir(worktree)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("CI", "1")
            .env("ORCA_ROOT_PATH", repo_root)
            .env("ORCA_WORKTREE_PATH", worktree)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("BASH_ENV")
            .env_remove("ENV")
            .env_remove("CDPATH")
            .kill_on_drop(true);

        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                let error = format!("spawning orca.yaml scripts.setup: {err}");
                self.record_orca_setup_failure(
                    repo_root,
                    repo_key,
                    worktree,
                    source_label,
                    Some(&script),
                    &error,
                    now,
                );
                return OrcaSetupOutcome::Failed {
                    script: Some(script),
                    error,
                };
            }
        };

        let pgid = child.id();
        let stdout_pipe = child.stdout.take();
        let stderr_pipe = child.stderr.take();

        let waited = tokio::time::timeout(timeout, async {
            let (status, stdout, stderr) = tokio::join!(
                child.wait(),
                read_pipe_bounded(stdout_pipe, ORCA_SETUP_OUTPUT_LIMIT),
                read_pipe_bounded(stderr_pipe, ORCA_SETUP_OUTPUT_LIMIT),
            );
            status.map(|status| (status, stdout, stderr))
        })
        .await;

        match waited {
            Ok(Ok((status, _, _))) if status.success() => {
                tracing::info!(
                    "worktree {}: ran trusted orca setup ({source_label})",
                    worktree.display()
                );
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "orca_setup_succeeded",
                        "source": source_label,
                        "repo_key": repo_key,
                        "repo_root": repo_root,
                        "worktree": worktree,
                        "script": script,
                        "resolved_script": resolved_script,
                    }),
                );
                OrcaSetupOutcome::Succeeded { script }
            }
            Ok(Ok((status, stdout, stderr))) => {
                let detail = {
                    let err_text = String::from_utf8_lossy(&stderr).trim().to_owned();
                    if !err_text.is_empty() {
                        err_text
                    } else {
                        String::from_utf8_lossy(&stdout).trim().to_owned()
                    }
                };
                let error = if detail.is_empty() {
                    format!("orca.yaml scripts.setup exited with status {status}")
                } else {
                    format!("orca.yaml scripts.setup failed ({status}): {detail}")
                };
                self.record_orca_setup_failure(
                    repo_root,
                    repo_key,
                    worktree,
                    source_label,
                    Some(&script),
                    &error,
                    now,
                );
                OrcaSetupOutcome::Failed {
                    script: Some(script),
                    error,
                }
            }
            Ok(Err(err)) => {
                let error = format!("waiting for orca.yaml scripts.setup: {err}");
                self.record_orca_setup_failure(
                    repo_root,
                    repo_key,
                    worktree,
                    source_label,
                    Some(&script),
                    &error,
                    now,
                );
                OrcaSetupOutcome::Failed {
                    script: Some(script),
                    error,
                }
            }
            Err(_) => {
                terminate_process_group_and_reap(&mut child, pgid).await;
                let timeout_label = if timeout.subsec_millis() == 0 {
                    format!("{}s", timeout.as_secs())
                } else {
                    format!("{}ms", timeout.as_millis())
                };
                let error = format!("orca.yaml scripts.setup timed out after {timeout_label}");
                tracing::warn!("worktree {}: {error}", worktree.display());
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "orca_setup_timed_out",
                        "source": source_label,
                        "repo_key": repo_key,
                        "repo_root": repo_root,
                        "worktree": worktree,
                        "script": script,
                        "resolved_script": resolved_script,
                        "timeout_ms": u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                        "error": error,
                    }),
                );
                OrcaSetupOutcome::TimedOut { script, timeout }
            }
        }
    }

    fn record_orca_setup_skipped(
        &self,
        repo_root: &Path,
        repo_key: Option<&str>,
        worktree: &Path,
        reason: &str,
        now: Timestamp,
    ) {
        let _ = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "orca_setup_skipped",
                "reason": reason,
                "repo_key": repo_key,
                "repo_root": repo_root,
                "worktree": worktree,
            }),
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn record_orca_setup_failure(
        &self,
        repo_root: &Path,
        repo_key: Option<&str>,
        worktree: &Path,
        source: &str,
        script: Option<&str>,
        error: &str,
        now: Timestamp,
    ) {
        tracing::warn!(
            "worktree {}: orca.yaml scripts.setup failed: {error}",
            worktree.display()
        );
        let _ = state::append_worktree_event(
            &self.home,
            &serde_json::json!({
                "at": now,
                "action": "orca_setup_failed",
                "source": source,
                "repo_key": repo_key,
                "repo_root": repo_root,
                "worktree": worktree,
                "script": script,
                "error": error,
            }),
        );
    }

    /// Best-effort pre-install of locked Bun dependencies (`bun install --frozen-lockfile
    /// --ignore-scripts --no-progress`) for Bun package directories (worktree root and
    /// immediate subdirectories containing real `package.json` + `bun.lock`/`bun.lockb`
    /// files) inside a freshly created daemon worktree.
    ///
    /// Guarantees:
    /// - Never runs lifecycle scripts (`--ignore-scripts`) or mutates lockfiles
    ///   (`--frozen-lockfile`).
    /// - Only installs when `<package_dir>/node_modules` is absent and ignored by git
    ///   (`git check-ignore -q`), so fresh worktrees remain clean for `WorktreeManager::cleanup`.
    /// - Never follows symlinked subdirectories.
    /// - Cleans up any partial `node_modules` created by a failed or timed-out install and
    ///   records a Trail Rule entry in `$BOARD_HOME/state/worktree-events.jsonl`.
    pub async fn seed_bun_deps(&self, worktree: &Path, now: Timestamp) -> Vec<BunDepsSeedOutcome> {
        let package_dirs = discover_bun_package_dirs(worktree).await;
        if package_dirs.is_empty() {
            return Vec::new();
        }

        let mut outcomes = Vec::with_capacity(package_dirs.len());
        let mut cached_bun: Option<Option<PathBuf>> = None;

        for package_dir in package_dirs {
            let node_modules = package_dir.join("node_modules");
            if tokio::fs::symlink_metadata(&node_modules).await.is_ok() {
                outcomes.push(BunDepsSeedOutcome::AlreadyPresent { package_dir });
                continue;
            }

            let rel_nm = match node_modules.strip_prefix(worktree) {
                Ok(rel) => format!("{}/", rel.to_string_lossy().replace('\\', "/")),
                Err(_) => continue,
            };
            let ignored = matches!(
                git(worktree, &["check-ignore", "-q", "--", &rel_nm], LOCAL).await,
                Ok(out) if out.ok
            );
            if !ignored {
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "bun_deps_seed_skipped",
                        "worktree": worktree,
                        "package_dir": package_dir,
                        "reason": format!("{rel_nm} is not ignored by git"),
                    }),
                );
                outcomes.push(BunDepsSeedOutcome::SkippedNotIgnored { package_dir });
                continue;
            }

            let bun_bin = cached_bun.get_or_insert_with(|| self.resolve_bun_bin());
            let Some(bun_bin) = bun_bin.as_ref() else {
                let _ = state::append_worktree_event(
                    &self.home,
                    &serde_json::json!({
                        "at": now,
                        "action": "bun_deps_seed_skipped",
                        "worktree": worktree,
                        "package_dir": package_dir,
                        "reason": "bun binary not found",
                    }),
                );
                outcomes.push(BunDepsSeedOutcome::SkippedNoBun { package_dir });
                continue;
            };

            let mut cmd = tokio::process::Command::new(bun_bin);
            cmd.args([
                "install",
                "--frozen-lockfile",
                "--ignore-scripts",
                "--no-progress",
            ])
            .current_dir(&package_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("CI", "1")
            .kill_on_drop(true);

            let child = match cmd.spawn() {
                Ok(child) => child,
                Err(err) => {
                    let error = format!("spawning {}: {err}", bun_bin.display());
                    tracing::warn!(
                        "worktree {}: bun deps seed failed in {}: {error}",
                        worktree.display(),
                        package_dir.display()
                    );
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "bun_deps_seed_failed",
                            "worktree": worktree,
                            "package_dir": package_dir,
                            "bun_bin": bun_bin,
                            "error": error,
                        }),
                    );
                    outcomes.push(BunDepsSeedOutcome::Failed { package_dir, error });
                    continue;
                }
            };

            match tokio::time::timeout(BUN_INSTALL_TIMEOUT, child.wait_with_output()).await {
                Ok(Ok(out)) if out.status.success() => {
                    tracing::info!(
                        "worktree {}: seeded Bun dependencies in {}",
                        worktree.display(),
                        package_dir.display()
                    );
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "bun_deps_seeded",
                            "worktree": worktree,
                            "package_dir": package_dir,
                            "bun_bin": bun_bin,
                        }),
                    );
                    outcomes.push(BunDepsSeedOutcome::Installed { package_dir });
                }
                Ok(Ok(out)) => {
                    let _ = tokio::fs::remove_dir_all(&node_modules).await;
                    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                    let error = if stderr.is_empty() {
                        format!("bun install exited with status {}", out.status)
                    } else {
                        format!("bun install failed ({}): {stderr}", out.status)
                    };
                    tracing::warn!(
                        "worktree {}: bun deps seed failed in {}: {error}",
                        worktree.display(),
                        package_dir.display()
                    );
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "bun_deps_seed_failed",
                            "worktree": worktree,
                            "package_dir": package_dir,
                            "bun_bin": bun_bin,
                            "error": error,
                        }),
                    );
                    outcomes.push(BunDepsSeedOutcome::Failed { package_dir, error });
                }
                Ok(Err(err)) => {
                    let _ = tokio::fs::remove_dir_all(&node_modules).await;
                    let error = format!("waiting for bun install: {err}");
                    tracing::warn!(
                        "worktree {}: bun deps seed failed in {}: {error}",
                        worktree.display(),
                        package_dir.display()
                    );
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "bun_deps_seed_failed",
                            "worktree": worktree,
                            "package_dir": package_dir,
                            "bun_bin": bun_bin,
                            "error": error,
                        }),
                    );
                    outcomes.push(BunDepsSeedOutcome::Failed { package_dir, error });
                }
                Err(_) => {
                    let _ = tokio::fs::remove_dir_all(&node_modules).await;
                    let error = format!(
                        "bun install timed out after {}s",
                        BUN_INSTALL_TIMEOUT.as_secs()
                    );
                    tracing::warn!(
                        "worktree {}: bun deps seed timed out in {}: {error}",
                        worktree.display(),
                        package_dir.display()
                    );
                    let _ = state::append_worktree_event(
                        &self.home,
                        &serde_json::json!({
                            "at": now,
                            "action": "bun_deps_seed_failed",
                            "worktree": worktree,
                            "package_dir": package_dir,
                            "bun_bin": bun_bin,
                            "error": error,
                        }),
                    );
                    outcomes.push(BunDepsSeedOutcome::Failed { package_dir, error });
                }
            }
        }

        outcomes
    }
}

async fn read_pipe_bounded<R: tokio::io::AsyncRead + Unpin>(
    pipe: Option<R>,
    limit: usize,
) -> Vec<u8> {
    let Some(mut reader) = pipe else {
        return Vec::new();
    };
    let mut kept = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match tokio::io::AsyncReadExt::read(&mut reader, &mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if kept.len() < limit {
                    let take = (limit - kept.len()).min(n);
                    kept.extend_from_slice(&chunk[..take]);
                }
            }
        }
    }
    kept
}

async fn terminate_process_group_and_reap(child: &mut tokio::process::Child, pgid: Option<u32>) {
    #[cfg(unix)]
    if let Some(raw) = pgid.and_then(|g| i32::try_from(g).ok()).filter(|&p| p > 0)
        && let Some(pid) = rustix::process::Pid::from_raw(raw)
    {
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
    #[cfg(not(unix))]
    let _ = pgid;
    let _ = child.kill().await;
    let _ = child.wait().await;
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SetupWord {
    value: String,
    allow_root_var: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedSetupCommand {
    /// Simple direct invocation of a script file (no shell metacharacters, no interpreter
    /// flags): `[interpreter?] <script_path> [args...]`.
    DirectScript {
        interpreter: Option<String>,
        script_path: SetupWord,
        args: Vec<String>,
    },
    /// Anything that uses shell syntax or is not a direct script-file invocation.
    /// Permitted only when explicitly configured in `config.toml` `[orca_setup.scripts]`;
    /// rejected when read from `orca.yaml`.
    ShellExpression,
}

fn split_simple_setup_words(raw: &str) -> Option<Vec<SetupWord>> {
    let mut words = Vec::new();
    let mut chars = raw.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch == ' ' || ch == '\t' {
            chars.next();
            continue;
        }
        if ch == '\n' || ch == '\r' || ch == '\0' {
            return None;
        }
        let mut value = String::new();
        let mut saw_single_quote = false;
        let mut saw_any = false;
        while let Some(&c) = chars.peek() {
            match c {
                ' ' | '\t' => break,
                '\n' | '\r' | '\0' | ';' | '&' | '|' | '<' | '>' | '(' | ')' | '`' | '*' | '?'
                | '[' | ']' | '~' | '!' | '#' | '\\' => return None,
                '\'' => {
                    chars.next();
                    saw_single_quote = true;
                    saw_any = true;
                    let mut closed = false;
                    for sc in chars.by_ref() {
                        if sc == '\'' {
                            closed = true;
                            break;
                        }
                        if matches!(sc, '\n' | '\r' | '\0') {
                            return None;
                        }
                        value.push(sc);
                    }
                    if !closed {
                        return None;
                    }
                }
                '"' => {
                    chars.next();
                    saw_any = true;
                    let mut closed = false;
                    while let Some(dc) = chars.next() {
                        match dc {
                            '"' => {
                                closed = true;
                                break;
                            }
                            '\n' | '\r' | '\0' | '`' => return None,
                            '\\' => {
                                let next = chars.next()?;
                                if matches!(next, '"' | '\\') {
                                    value.push(next);
                                } else {
                                    return None;
                                }
                            }
                            _ => value.push(dc),
                        }
                    }
                    if !closed {
                        return None;
                    }
                }
                _ => {
                    chars.next();
                    saw_any = true;
                    value.push(c);
                }
            }
        }
        if saw_any {
            words.push(SetupWord {
                value,
                allow_root_var: !saw_single_quote,
            });
        }
    }
    if words.is_empty() {
        return None;
    }
    Some(words)
}

fn is_allowed_shell_interpreter(token: &str) -> bool {
    matches!(
        token,
        "sh" | "/bin/sh"
            | "bash"
            | "/bin/bash"
            | "/usr/bin/bash"
            | "zsh"
            | "/bin/zsh"
            | "/usr/bin/zsh"
            | "dash"
            | "/bin/dash"
            | "/usr/bin/dash"
    )
}

fn is_bare_shell_name(token: &str) -> bool {
    matches!(token, "sh" | "bash" | "zsh" | "dash")
}

fn strip_orca_root_prefix(word: &SetupWord) -> Option<&str> {
    if !word.allow_root_var {
        return None;
    }
    word.value
        .strip_prefix("$ORCA_ROOT_PATH/")
        .or_else(|| word.value.strip_prefix("${ORCA_ROOT_PATH}/"))
}

fn token_has_disallowed_dollar(word: &SetupWord, allow_leading_root_var: bool) -> bool {
    if !word.allow_root_var {
        return false;
    }
    if allow_leading_root_var && let Some(rest) = strip_orca_root_prefix(word) {
        return rest.contains('$');
    }
    word.value.contains('$')
}

/// Classifies a setup command string into either a direct script-file invocation (no shell
/// metacharacters or interpreter flags) or an arbitrary shell expression.
fn parse_setup_command(raw: &str) -> ParsedSetupCommand {
    let Some(words) = split_simple_setup_words(raw.trim()) else {
        return ParsedSetupCommand::ShellExpression;
    };

    let (interpreter, script_idx) = if matches!(words[0].value.as_str(), "env" | "/usr/bin/env") {
        if words.len() < 3
            || token_has_disallowed_dollar(&words[0], false)
            || token_has_disallowed_dollar(&words[1], false)
            || !is_bare_shell_name(&words[1].value)
        {
            return ParsedSetupCommand::ShellExpression;
        }
        (Some(words[1].value.clone()), 2)
    } else if is_allowed_shell_interpreter(&words[0].value) {
        if words.len() < 2 || token_has_disallowed_dollar(&words[0], false) {
            return ParsedSetupCommand::ShellExpression;
        }
        (Some(words[0].value.clone()), 1)
    } else if words[0].value.contains('/') && !words[0].value.starts_with('-') {
        (None, 0)
    } else {
        return ParsedSetupCommand::ShellExpression;
    };

    let script_word = &words[script_idx];
    if script_word.value.is_empty()
        || script_word.value.starts_with('-')
        || token_has_disallowed_dollar(script_word, true)
    {
        return ParsedSetupCommand::ShellExpression;
    }

    let mut args = Vec::with_capacity(words.len().saturating_sub(script_idx + 1));
    for arg in &words[script_idx + 1..] {
        if token_has_disallowed_dollar(arg, false) {
            return ParsedSetupCommand::ShellExpression;
        }
        args.push(arg.value.clone());
    }

    ParsedSetupCommand::DirectScript {
        interpreter,
        script_path: script_word.clone(),
        args,
    }
}

async fn verify_trusted_main_file(
    repo_root: &Path,
    worktree: &Path,
    file: &Path,
) -> std::result::Result<PathBuf, String> {
    let canonical_root = tokio::fs::canonicalize(repo_root)
        .await
        .map_err(|err| format!("canonicalizing repo root {}: {err}", repo_root.display()))?;
    let canonical_wt = tokio::fs::canonicalize(worktree)
        .await
        .map_err(|err| format!("canonicalizing worktree {}: {err}", worktree.display()))?;
    let canonical_file = tokio::fs::canonicalize(file)
        .await
        .map_err(|err| format!("canonicalizing {}: {err}", file.display()))?;

    if canonical_file == canonical_root || !canonical_file.starts_with(&canonical_root) {
        return Err(format!(
            "{} resolves outside trusted main checkout {}",
            file.display(),
            repo_root.display()
        ));
    }
    if canonical_file.starts_with(&canonical_wt) {
        return Err(format!(
            "{} resolves inside untrusted worktree {}",
            file.display(),
            worktree.display()
        ));
    }
    Ok(canonical_file)
}

async fn resolve_trusted_script_path(
    repo_root: &Path,
    worktree: &Path,
    word: &SetupWord,
    allow_host_absolute: bool,
) -> std::result::Result<PathBuf, String> {
    let (candidate, must_stay_in_repo_root) = if let Some(rel) = strip_orca_root_prefix(word) {
        if rel.is_empty() {
            return Err("setup script path after $ORCA_ROOT_PATH/ is empty".to_owned());
        }
        let rel_path = Path::new(rel);
        if rel_path.is_absolute()
            || rel_path
                .components()
                .any(|c| matches!(c, Component::ParentDir))
        {
            return Err(format!(
                "setup script path {:?} must stay within trusted main checkout",
                word.value
            ));
        }
        (repo_root.join(rel_path), true)
    } else {
        let raw_path = Path::new(&word.value);
        if raw_path
            .components()
            .any(|c| matches!(c, Component::ParentDir))
        {
            return Err(format!(
                "setup script path {:?} must not contain '..'",
                word.value
            ));
        }
        if raw_path.is_absolute() {
            (raw_path.to_path_buf(), !allow_host_absolute)
        } else {
            (repo_root.join(raw_path), true)
        }
    };

    if must_stay_in_repo_root {
        let meta = tokio::fs::symlink_metadata(&candidate)
            .await
            .map_err(|err| {
                format!(
                    "inspecting trusted setup script {}: {err}",
                    candidate.display()
                )
            })?;
        if !meta.file_type().is_file() {
            return Err(format!(
                "trusted setup script {} is not a regular file",
                candidate.display()
            ));
        }
        verify_trusted_main_file(repo_root, worktree, &candidate).await
    } else {
        let meta = tokio::fs::metadata(&candidate).await.map_err(|err| {
            format!(
                "inspecting trusted setup script {}: {err}",
                candidate.display()
            )
        })?;
        if !meta.is_file() {
            return Err(format!(
                "trusted setup script {} is not a regular file",
                candidate.display()
            ));
        }
        let canonical_wt = tokio::fs::canonicalize(worktree)
            .await
            .map_err(|err| format!("canonicalizing worktree {}: {err}", worktree.display()))?;
        let canonical_file = tokio::fs::canonicalize(&candidate)
            .await
            .map_err(|err| format!("canonicalizing {}: {err}", candidate.display()))?;
        if canonical_file.starts_with(&canonical_wt) {
            return Err(format!(
                "setup script {} resolves inside untrusted worktree {}",
                candidate.display(),
                worktree.display()
            ));
        }
        Ok(canonical_file)
    }
}

async fn build_orca_setup_command(
    repo_root: &Path,
    worktree: &Path,
    script: &str,
    source: &OrcaSetupSource,
) -> std::result::Result<(tokio::process::Command, Option<PathBuf>), String> {
    match parse_setup_command(script) {
        ParsedSetupCommand::DirectScript {
            interpreter,
            script_path,
            args,
        } => {
            let allow_host_absolute = matches!(source, OrcaSetupSource::ConfiguredAllowlist(_));
            let canonical_script =
                resolve_trusted_script_path(repo_root, worktree, &script_path, allow_host_absolute)
                    .await?;
            let mut cmd = match interpreter {
                Some(interp) => {
                    let mut cmd = tokio::process::Command::new(interp);
                    cmd.arg(&canonical_script);
                    cmd
                }
                None => tokio::process::Command::new(&canonical_script),
            };
            cmd.args(args);
            Ok((cmd, Some(canonical_script)))
        }
        ParsedSetupCommand::ShellExpression => match source {
            OrcaSetupSource::TrustedMainCheckout => Err(
                "orca.yaml scripts.setup must invoke a script file in the trusted main checkout \
                 (for example 'bash scripts/init_worktree.sh'), or configure an explicit command \
                 under [orca_setup.scripts] in config.toml"
                    .to_owned(),
            ),
            OrcaSetupSource::ConfiguredAllowlist(_) => {
                #[cfg(unix)]
                let cmd = {
                    let mut cmd = tokio::process::Command::new("/bin/sh");
                    cmd.args(["-c", script]);
                    cmd
                };
                #[cfg(windows)]
                let cmd = {
                    let mut cmd = tokio::process::Command::new("cmd");
                    cmd.args(["/C", script]);
                    cmd
                };
                Ok((cmd, None))
            }
        },
    }
}

/// Extracts `scripts.setup` from `orca.yaml` contents.
///
/// Returns:
/// - `Ok(Some(script))` when `scripts.setup` is a non-empty string scalar (plain, single- or
///   double-quoted, block `|`/`>`, or inside a `scripts: { ... }` flow mapping).
/// - `Ok(None)` when `scripts` or `scripts.setup` is absent, empty, whitespace-only, or null.
/// - `Err(reason)` when `orca.yaml` has invalid syntax around `scripts`/`scripts.setup` or
///   uses a non-string value (such as a sequence or mapping) for `scripts.setup`.
fn parse_orca_setup_script(raw: &str) -> std::result::Result<Option<String>, String> {
    let text = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let lines: Vec<&str> = text.lines().collect();
    let mut in_scripts = false;
    let mut scripts_child_indent: Option<usize> = None;
    let mut i = 0usize;

    while i < lines.len() {
        let line = lines[i];
        let indent = line.bytes().take_while(|&b| b == b' ').count();
        let rest = &line[indent..];

        if !in_scripts && indent > 0 {
            i += 1;
            continue;
        }
        if in_scripts
            && let Some(expected) = scripts_child_indent
            && indent > expected
        {
            i += 1;
            continue;
        }

        if rest.trim().is_empty() || rest.trim_start().starts_with('#') {
            i += 1;
            continue;
        }
        if rest.starts_with('\t') {
            return Err("tabs are not allowed for YAML indentation".to_owned());
        }

        if !in_scripts {
            if rest == "---" || rest.starts_with("--- ") || rest.starts_with("---\t") {
                i += 1;
                continue;
            }
            if rest == "..." || rest.starts_with("... ") || rest.starts_with("...\t") {
                break;
            }
            if let Some((key, after_colon)) = parse_yaml_mapping_line(rest)?
                && key == "scripts"
            {
                let val = after_colon.trim();
                if val.is_empty() || val.starts_with('#') {
                    in_scripts = true;
                    scripts_child_indent = None;
                } else if val.starts_with('{') {
                    return parse_yaml_flow_scripts_setup(val);
                } else if is_yaml_null(strip_plain_comment(val)) {
                    return Ok(None);
                } else {
                    return Err("orca.yaml scripts must be a mapping".to_owned());
                }
            }
            i += 1;
            continue;
        }

        // Inside top-level `scripts:` block.
        if indent == 0 {
            break;
        }
        let expected = match scripts_child_indent {
            Some(expected) => expected,
            None => {
                if rest == "-" || rest.starts_with("- ") || rest.starts_with("-\t") {
                    return Err("orca.yaml scripts must be a mapping".to_owned());
                }
                scripts_child_indent = Some(indent);
                indent
            }
        };
        if indent < expected {
            return Err("inconsistent indentation under scripts in orca.yaml".to_owned());
        }

        let Some((key, after_colon)) = parse_yaml_mapping_line(rest)? else {
            return Err("expected mapping key under scripts in orca.yaml".to_owned());
        };
        if key != "setup" {
            i += 1;
            continue;
        }

        let val = after_colon.trim();
        if val.is_empty() || val.starts_with('#') {
            // Look ahead for a nested value on the next non-blank, non-comment line.
            let mut j = i + 1;
            while j < lines.len() {
                let next_line = lines[j];
                let next_indent = next_line.bytes().take_while(|&b| b == b' ').count();
                let next_rest = &next_line[next_indent..];
                if next_rest.trim().is_empty() || next_rest.trim_start().starts_with('#') {
                    j += 1;
                    continue;
                }
                if next_indent <= expected {
                    return Ok(None);
                }
                if next_rest.starts_with('\t') {
                    return Err("tabs are not allowed for YAML indentation".to_owned());
                }
                if next_rest == "-"
                    || next_rest.starts_with("- ")
                    || next_rest.starts_with("-\t")
                    || next_rest.starts_with('[')
                    || next_rest.starts_with('{')
                    || parse_yaml_mapping_line(next_rest)?.is_some()
                {
                    return Err("orca.yaml scripts.setup must be a string".to_owned());
                }
                return parse_yaml_inline_scalar(next_rest);
            }
            return Ok(None);
        }

        if val.starts_with('|') || val.starts_with('>') {
            let block = parse_yaml_block_scalar(val, &lines, i + 1, expected)?;
            return Ok((!block.trim().is_empty()).then_some(block));
        }

        return parse_yaml_inline_scalar(val);
    }

    Ok(None)
}

fn parse_yaml_inline_scalar(val: &str) -> std::result::Result<Option<String>, String> {
    let val = val.trim();
    if val.is_empty() || val.starts_with('#') {
        return Ok(None);
    }
    if val.starts_with('"') {
        let parsed = parse_yaml_double_quoted(val)?;
        return Ok((!parsed.trim().is_empty()).then_some(parsed));
    }
    if val.starts_with('\'') {
        let parsed = parse_yaml_single_quoted(val)?;
        return Ok((!parsed.trim().is_empty()).then_some(parsed));
    }
    if val.starts_with('[') || val.starts_with('{') {
        return Err("orca.yaml scripts.setup must be a string".to_owned());
    }
    let plain = strip_plain_comment(val);
    if plain.is_empty() || is_yaml_null(plain) {
        return Ok(None);
    }
    Ok(Some(plain.to_owned()))
}

fn is_yaml_null(s: &str) -> bool {
    matches!(s, "~" | "null" | "Null" | "NULL")
}

/// Strips an inline `# ...` comment from a plain YAML scalar, only when `#` is preceded by
/// ASCII whitespace (so unquoted `#` inside tokens like `foo#bar` is preserved).
fn strip_plain_comment(s: &str) -> &str {
    let bytes = s.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        if b == b'#' && (idx == 0 || matches!(bytes[idx - 1], b' ' | b'\t')) {
            return s[..idx].trim_end();
        }
    }
    s.trim_end()
}

/// Splits a YAML mapping line (`key: value`, `"key": value`, or `'key': value`) into
/// `(key, rest_after_colon)`. Returns `Ok(None)` when no key separator `:` is present.
fn parse_yaml_mapping_line(line: &str) -> std::result::Result<Option<(String, &str)>, String> {
    if line.starts_with('"') {
        let (key, tail) = split_yaml_double_quoted(line)?;
        let tail = tail.trim_start();
        let Some(after) = tail.strip_prefix(':') else {
            return Ok(None);
        };
        if after.is_empty() || after.starts_with(' ') || after.starts_with('\t') {
            return Ok(Some((key, after)));
        }
        return Ok(None);
    }
    if line.starts_with('\'') {
        let (key, tail) = split_yaml_single_quoted(line)?;
        let tail = tail.trim_start();
        let Some(after) = tail.strip_prefix(':') else {
            return Ok(None);
        };
        if after.is_empty() || after.starts_with(' ') || after.starts_with('\t') {
            return Ok(Some((key, after)));
        }
        return Ok(None);
    }

    let bytes = line.as_bytes();
    for (idx, &b) in bytes.iter().enumerate() {
        if b == b':' {
            let next_is_sep = idx + 1 == bytes.len() || matches!(bytes[idx + 1], b' ' | b'\t');
            if next_is_sep {
                let key = line[..idx].trim();
                if key.is_empty() {
                    return Ok(None);
                }
                return Ok(Some((key.to_owned(), &line[idx + 1..])));
            }
        }
    }
    Ok(None)
}

fn split_yaml_double_quoted(s: &str) -> std::result::Result<(String, &str), String> {
    let inner = s
        .strip_prefix('"')
        .ok_or_else(|| "expected '\"' to start double-quoted string".to_owned())?;
    let mut out = String::new();
    let mut chars = inner.char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '"' => return Ok((out, &inner[idx + 1..])),
            '\\' => {
                let Some((_, esc)) = chars.next() else {
                    return Err("unterminated escape sequence in double-quoted string".to_owned());
                };
                match esc {
                    '\\' => out.push('\\'),
                    '"' => out.push('"'),
                    '/' => out.push('/'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    '0' => out.push('\0'),
                    'a' => out.push('\x07'),
                    'b' => out.push('\x08'),
                    'e' => out.push('\x1b'),
                    'f' => out.push('\x0c'),
                    'v' => out.push('\x0b'),
                    ' ' => out.push(' '),
                    'x' | 'u' => {
                        let digits = if esc == 'x' { 2 } else { 4 };
                        let mut hex = String::with_capacity(digits);
                        for _ in 0..digits {
                            let Some((_, h)) = chars.next() else {
                                return Err(
                                    "incomplete hex escape in double-quoted string".to_owned()
                                );
                            };
                            hex.push(h);
                        }
                        let code = u32::from_str_radix(&hex, 16).map_err(|_| {
                            format!("invalid hex escape \\{esc}{hex} in double-quoted string")
                        })?;
                        let decoded = char::from_u32(code).ok_or_else(|| {
                            format!("invalid unicode scalar \\{esc}{hex} in double-quoted string")
                        })?;
                        out.push(decoded);
                    }
                    other => {
                        return Err(format!(
                            "unsupported escape sequence \\{other} in double-quoted string"
                        ));
                    }
                }
            }
            _ => out.push(ch),
        }
    }
    Err("unterminated double-quoted string".to_owned())
}

fn parse_yaml_double_quoted(s: &str) -> std::result::Result<String, String> {
    let (out, tail) = split_yaml_double_quoted(s)?;
    let tail = tail.trim();
    if tail.is_empty() || tail.starts_with('#') {
        Ok(out)
    } else {
        Err(format!(
            "unexpected trailing content after double-quoted string: {tail:?}"
        ))
    }
}

fn split_yaml_single_quoted(s: &str) -> std::result::Result<(String, &str), String> {
    let inner = s
        .strip_prefix('\'')
        .ok_or_else(|| "expected '\'' to start single-quoted string".to_owned())?;
    let mut out = String::new();
    let mut chars = inner.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if ch == '\'' {
            if let Some(&(_, '\'')) = chars.peek() {
                chars.next();
                out.push('\'');
            } else {
                return Ok((out, &inner[idx + 1..]));
            }
        } else {
            out.push(ch);
        }
    }
    Err("unterminated single-quoted string".to_owned())
}

fn parse_yaml_single_quoted(s: &str) -> std::result::Result<String, String> {
    let (out, tail) = split_yaml_single_quoted(s)?;
    let tail = tail.trim();
    if tail.is_empty() || tail.starts_with('#') {
        Ok(out)
    } else {
        Err(format!(
            "unexpected trailing content after single-quoted string: {tail:?}"
        ))
    }
}

fn parse_yaml_flow_scripts_setup(val: &str) -> std::result::Result<Option<String>, String> {
    let inner_start = val
        .strip_prefix('{')
        .ok_or_else(|| "expected '{' for flow mapping".to_owned())?;
    // Find matching closing `}` outside quotes and nested brackets.
    let mut depth = 1usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut close_idx = None;
    for (idx, ch) in inner_start.char_indices() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        match ch {
            '"' => in_double = true,
            '\'' => in_single = true,
            '{' | '[' => depth += 1,
            '}' | ']' => {
                depth -= 1;
                if depth == 0 {
                    if ch != '}' {
                        return Err("mismatched closing bracket in scripts flow mapping".to_owned());
                    }
                    close_idx = Some(idx);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(close_idx) = close_idx else {
        return Err("unterminated scripts flow mapping in orca.yaml".to_owned());
    };
    let tail = inner_start[close_idx + 1..].trim();
    if !tail.is_empty() && !tail.starts_with('#') {
        return Err(format!(
            "unexpected trailing content after scripts flow mapping: {tail:?}"
        ));
    }

    let body = &inner_start[..close_idx];
    // Split top-level comma-separated entries inside `{ ... }`.
    let mut entries = Vec::new();
    let mut start = 0usize;
    let mut nested = 0usize;
    let mut in_s = false;
    let mut in_d = false;
    let mut esc = false;
    for (idx, ch) in body.char_indices() {
        if in_d {
            if esc {
                esc = false;
            } else if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                in_d = false;
            }
            continue;
        }
        if in_s {
            if ch == '\'' {
                in_s = false;
            }
            continue;
        }
        match ch {
            '"' => in_d = true,
            '\'' => in_s = true,
            '{' | '[' => nested += 1,
            '}' | ']' => nested = nested.saturating_sub(1),
            ',' if nested == 0 => {
                entries.push(&body[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    entries.push(&body[start..]);

    for entry in entries {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((key, after_colon)) = parse_yaml_mapping_line(entry)? else {
            return Err("invalid entry in scripts flow mapping in orca.yaml".to_owned());
        };
        if key == "setup" {
            return parse_yaml_inline_scalar(after_colon);
        }
    }
    Ok(None)
}

#[derive(Clone, Copy)]
enum YamlChomp {
    Clip,
    Strip,
    Keep,
}

fn parse_yaml_block_scalar(
    header: &str,
    lines: &[&str],
    start_idx: usize,
    parent_indent: usize,
) -> std::result::Result<String, String> {
    let folded = header.starts_with('>');
    let mut chomp = YamlChomp::Clip;
    let mut seen_chomp = false;
    let mut explicit_indent: Option<usize> = None;

    let indicator_tail = &header[1..];
    let mut rest_after_indicators = indicator_tail;
    for (idx, ch) in indicator_tail.char_indices() {
        match ch {
            '-' | '+' => {
                if seen_chomp {
                    return Err("duplicate chomp indicator in YAML block scalar header".to_owned());
                }
                seen_chomp = true;
                chomp = if ch == '-' {
                    YamlChomp::Strip
                } else {
                    YamlChomp::Keep
                };
                rest_after_indicators = &indicator_tail[idx + ch.len_utf8()..];
            }
            '1'..='9' => {
                if explicit_indent.is_some() {
                    return Err(
                        "duplicate indentation indicator in YAML block scalar header".to_owned(),
                    );
                }
                explicit_indent = Some((ch as u8 - b'0') as usize);
                rest_after_indicators = &indicator_tail[idx + ch.len_utf8()..];
            }
            ' ' | '\t' | '#' => {
                rest_after_indicators = &indicator_tail[idx..];
                break;
            }
            _ => {
                return Err(format!("invalid YAML block scalar header: {header:?}"));
            }
        }
    }
    let trailing = rest_after_indicators.trim();
    if !trailing.is_empty() && !trailing.starts_with('#') {
        return Err(format!("invalid YAML block scalar header: {header:?}"));
    }

    let content_indent = match explicit_indent {
        Some(m) => parent_indent + m,
        None => {
            let mut inferred = None;
            for line in &lines[start_idx..] {
                if line.trim().is_empty() {
                    continue;
                }
                let spaces = line.bytes().take_while(|&b| b == b' ').count();
                if spaces <= parent_indent {
                    break;
                }
                inferred = Some(spaces);
                break;
            }
            let Some(indent) = inferred else {
                return Ok(String::new());
            };
            indent
        }
    };

    let mut collected: Vec<&str> = Vec::new();
    for line in &lines[start_idx..] {
        let spaces = line.bytes().take_while(|&b| b == b' ').count();
        if line.trim().is_empty() {
            if spaces > content_indent {
                collected.push(&line[content_indent..]);
            } else {
                collected.push("");
            }
            continue;
        }
        if spaces < content_indent {
            break;
        }
        collected.push(&line[content_indent..]);
    }

    let mut trailing_empty = 0usize;
    while collected.last().is_some_and(|l| l.is_empty()) {
        collected.pop();
        trailing_empty += 1;
    }
    if collected.is_empty() {
        return Ok(String::new());
    }

    let mut out = if !folded {
        collected.join("\n")
    } else {
        let mut folded_out = String::new();
        let mut prev_more_indented = false;
        let mut pending_blanks = 0usize;
        for line in collected {
            if line.is_empty() {
                pending_blanks += 1;
                continue;
            }
            let more_indented = line.starts_with(' ') || line.starts_with('\t');
            if !folded_out.is_empty() {
                if pending_blanks > 0 {
                    let newlines = if prev_more_indented || more_indented {
                        pending_blanks + 1
                    } else {
                        pending_blanks
                    };
                    for _ in 0..newlines {
                        folded_out.push('\n');
                    }
                } else if prev_more_indented || more_indented {
                    folded_out.push('\n');
                } else {
                    folded_out.push(' ');
                }
            }
            folded_out.push_str(line);
            prev_more_indented = more_indented;
            pending_blanks = 0;
        }
        folded_out
    };

    match chomp {
        YamlChomp::Strip => {}
        YamlChomp::Clip => out.push('\n'),
        YamlChomp::Keep => {
            out.push('\n');
            for _ in 0..trailing_empty {
                out.push('\n');
            }
        }
    }
    Ok(out)
}

async fn is_real_file(path: &Path) -> bool {
    matches!(
        tokio::fs::symlink_metadata(path).await,
        Ok(meta) if meta.file_type().is_file()
    )
}

async fn is_bun_package_dir(dir: &Path) -> bool {
    is_real_file(&dir.join("package.json")).await
        && (is_real_file(&dir.join("bun.lock")).await || is_real_file(&dir.join("bun.lockb")).await)
}

async fn discover_bun_package_dirs(worktree: &Path) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if is_bun_package_dir(worktree).await {
        dirs.push(worktree.to_path_buf());
    }
    let Ok(mut rd) = tokio::fs::read_dir(worktree).await else {
        return dirs;
    };
    let mut subdirs = Vec::new();
    while let Ok(Some(entry)) = rd.next_entry().await {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.starts_with('.')
            || matches!(
                name_str.as_ref(),
                "target" | "node_modules" | "dist" | "vendor"
            )
        {
            continue;
        }
        let Ok(file_type) = entry.file_type().await else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        subdirs.push(entry.path());
    }
    subdirs.sort();
    for subdir in subdirs {
        if is_bun_package_dir(&subdir).await {
            dirs.push(subdir);
        }
    }
    dirs
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Locates `bun` from `PATH`, `$BUN_INSTALL/bin`, `~/.bun/bin`, or standard user/system
/// bin directories (a daemon started by `launchd` or `systemd` has a short `PATH`).
pub fn locate_bun() -> Option<PathBuf> {
    let path_env = std::env::var_os("PATH");
    let bun_install = std::env::var_os("BUN_INSTALL")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let home = dirs::home_dir();
    locate_bun_in(
        path_env.as_deref(),
        bun_install.as_deref(),
        home.as_deref(),
        &[
            Path::new("/opt/homebrew/bin"),
            Path::new("/usr/local/bin"),
            Path::new("/usr/bin"),
        ],
    )
}

fn locate_bun_in(
    path_env: Option<&OsStr>,
    bun_install: Option<&Path>,
    home: Option<&Path>,
    fallback_dirs: &[&Path],
) -> Option<PathBuf> {
    let bin_name = if cfg!(windows) { "bun.exe" } else { "bun" };
    let mut dirs = path_env
        .map(|path| std::env::split_paths(path).collect::<Vec<_>>())
        .unwrap_or_default();
    if let Some(install_root) = bun_install {
        dirs.push(install_root.join("bin"));
    }
    if let Some(home_dir) = home {
        dirs.push(home_dir.join(".bun").join("bin"));
        dirs.push(home_dir.join(".local").join("bin"));
    }
    dirs.extend(fallback_dirs.iter().map(|p| p.to_path_buf()));
    dirs.into_iter()
        .map(|dir| dir.join(bin_name))
        .find(|candidate| is_executable_file(candidate))
}

pub(crate) fn same_path_paths(a: &Path, b: &Path) -> bool {
    let canon_a = std::fs::canonicalize(a).ok();
    let canon_b = std::fs::canonicalize(b).ok();
    same_path(a, b, canon_a.as_deref(), canon_b.as_deref())
}

fn same_path(a: &Path, b: &Path, canon_a: Option<&Path>, canon_b: Option<&Path>) -> bool {
    if let (Some(ca), Some(cb)) = (canon_a, canon_b) {
        return ca == cb;
    }
    a == b
}

/// Finds the linked git worktree checked out to `refs/heads/<branch>` in `repo_root`,
/// skipping bare/prunable entries and never returning `repo_root` itself.
pub async fn find_worktree_for_branch(repo_root: &Path, branch: &str) -> Result<Option<PathBuf>> {
    if !valid_branch_name(branch) {
        return Ok(None);
    }
    let out = git(repo_root, &["worktree", "list", "--porcelain"], LOCAL).await?;
    if !out.ok {
        bail!(
            "git worktree list --porcelain in {} failed: {}",
            repo_root.display(),
            out.stderr.trim()
        );
    }
    let want_ref = format!("refs/heads/{branch}");
    for block in out.stdout.split("\n\n") {
        let mut path: Option<PathBuf> = None;
        let mut matched_branch = false;
        let mut bare_or_prunable = false;
        for line in block.lines() {
            if let Some(rest) = line.strip_prefix("worktree ") {
                path = Some(PathBuf::from(rest.trim()));
            } else if let Some(rest) = line.strip_prefix("branch ") {
                matched_branch = rest.trim() == want_ref;
            } else if line == "bare" || line.starts_with("prunable") {
                bare_or_prunable = true;
            }
        }
        if matched_branch
            && !bare_or_prunable
            && let Some(wt_path) = path
            && !same_path_paths(&wt_path, repo_root)
        {
            return Ok(Some(wt_path));
        }
    }
    Ok(None)
}

async fn dir_is_non_empty(path: &Path) -> bool {
    match tokio::fs::read_dir(path).await {
        Ok(mut rd) => matches!(rd.next_entry().await, Ok(Some(_))),
        Err(_) => false,
    }
}

/// Atomically copy-on-write clones directory `src` to `dst` using platform CoW primitives
/// ONLY (APFS `cp -c -a` after verifying same-device APFS on macOS; `cp --reflink=always -a`
/// on Linux).
///
/// Guarantees:
/// - Never follows a symlinked `src` directory.
/// - Never falls back to a multi-GB physical byte copy when CoW is unavailable.
/// - Stages into a hidden sibling directory and renames atomically into `dst`, cleaning up
///   the staging directory on any failure or timeout so `dst` is never left half-populated.
pub async fn cow_clone_dir(src: &Path, dst: &Path) -> CowCloneOutcome {
    let src_meta = match tokio::fs::symlink_metadata(src).await {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return CowCloneOutcome::SourceMissing;
        }
        Err(err) => {
            return CowCloneOutcome::Failed {
                error: format!("stat {}: {err}", src.display()),
            };
        }
    };
    if !src_meta.file_type().is_dir() {
        return CowCloneOutcome::SkippedInvalidSource {
            reason: format!("{} is not a real directory", src.display()),
        };
    }
    if !dir_is_non_empty(src).await {
        return CowCloneOutcome::SourceEmpty;
    }
    if tokio::fs::symlink_metadata(dst).await.is_ok() {
        return CowCloneOutcome::DestinationExists;
    }
    let Some(dst_parent) = dst.parent() else {
        return CowCloneOutcome::Failed {
            error: format!("destination {} has no parent directory", dst.display()),
        };
    };
    let dst_parent_meta = match tokio::fs::metadata(dst_parent).await {
        Ok(meta) if meta.is_dir() => meta,
        Ok(_) => {
            return CowCloneOutcome::Failed {
                error: format!(
                    "destination parent {} is not a directory",
                    dst_parent.display()
                ),
            };
        }
        Err(err) => {
            return CowCloneOutcome::Failed {
                error: format!("stat {}: {err}", dst_parent.display()),
            };
        }
    };

    if let (Ok(canon_src), Ok(canon_dst_parent)) = (
        std::fs::canonicalize(src),
        std::fs::canonicalize(dst_parent),
    ) && (canon_dst_parent == canon_src || canon_dst_parent.starts_with(&canon_src))
    {
        return CowCloneOutcome::SkippedInvalidSource {
            reason: format!(
                "destination parent {} is inside source {}",
                dst_parent.display(),
                src.display()
            ),
        };
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if src_meta.dev() != dst_parent_meta.dev() {
            return CowCloneOutcome::Unsupported {
                reason: format!(
                    "source {} and destination {} are on different filesystems",
                    src.display(),
                    dst_parent.display()
                ),
            };
        }
    }

    #[cfg(target_os = "macos")]
    {
        match is_apfs_path(dst_parent).await {
            Ok(true) => {}
            Ok(false) => {
                return CowCloneOutcome::Unsupported {
                    reason: format!("{} is not on an APFS filesystem", dst_parent.display()),
                };
            }
            Err(err) => {
                return CowCloneOutcome::Unsupported {
                    reason: format!(
                        "could not confirm APFS for {}: {err:#}",
                        dst_parent.display()
                    ),
                };
            }
        }
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (src, dst, dst_parent);
        return CowCloneOutcome::Unsupported {
            reason: "CoW directory cloning is only supported on macOS APFS and Linux reflink filesystems"
                .to_owned(),
        };
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let seq = COW_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let file_name = dst.file_name().and_then(|n| n.to_str()).unwrap_or("target");
        let staging = dst_parent.join(format!(".{file_name}.cow-seed-{pid}-{seq}"));
        let _ = tokio::fs::remove_dir_all(&staging).await;

        let mut cmd = tokio::process::Command::new("cp");
        #[cfg(target_os = "macos")]
        {
            cmd.args(["-c", "-a", "--"]);
        }
        #[cfg(target_os = "linux")]
        {
            cmd.args(["--reflink=always", "-a", "--"]);
        }
        cmd.arg(src)
            .arg(&staging)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("LC_ALL", "C")
            .kill_on_drop(true);

        let child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                return CowCloneOutcome::Failed {
                    error: format!("spawning cp for CoW clone: {err}"),
                };
            }
        };
        let out = match tokio::time::timeout(COW_CLONE_TIMEOUT, child.wait_with_output()).await {
            Ok(Ok(out)) => out,
            Ok(Err(err)) => {
                let _ = tokio::fs::remove_dir_all(&staging).await;
                return CowCloneOutcome::Failed {
                    error: format!("running cp for CoW clone: {err}"),
                };
            }
            Err(_) => {
                let _ = tokio::fs::remove_dir_all(&staging).await;
                return CowCloneOutcome::Failed {
                    error: format!(
                        "CoW clone from {} to {} timed out after {}s",
                        src.display(),
                        dst.display(),
                        COW_CLONE_TIMEOUT.as_secs()
                    ),
                };
            }
        };
        if !out.status.success() {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            if is_cow_unsupported_stderr(&stderr) {
                return CowCloneOutcome::Unsupported {
                    reason: if stderr.is_empty() {
                        "filesystem does not support CoW reflinks".to_owned()
                    } else {
                        stderr
                    },
                };
            }
            return CowCloneOutcome::Failed {
                error: if stderr.is_empty() {
                    format!("cp exited with status {}", out.status)
                } else {
                    format!("cp failed: {stderr}")
                },
            };
        }
        if tokio::fs::symlink_metadata(dst).await.is_ok() {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return CowCloneOutcome::DestinationExists;
        }
        if let Err(err) = tokio::fs::rename(&staging, dst).await {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return CowCloneOutcome::Failed {
                error: format!("moving staged clone into {}: {err}", dst.display()),
            };
        }
        CowCloneOutcome::Cloned
    }
}

/// RAII guard for a shared advisory lock (`flock`) on `<target_dir>/.cargo-lock`.
///
/// Explicitly calls `unlock()` (`flock(LOCK_UN)`) on drop so the lock on the open file
/// description is released immediately even if a concurrently spawned child process
/// (`fork()` before `exec()` closes `O_CLOEXEC` descriptors) briefly holds a duplicate FD.
struct CargoTargetLockGuard(std::fs::File);

impl Drop for CargoTargetLockGuard {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Acquires a non-blocking shared lock on `<target_dir>/.cargo-lock` when present,
/// ensuring no active Cargo build holds the exclusive lock while we CoW-clone `target/`.
/// Returns `Ok(None)` when `.cargo-lock` does not exist yet.
/// Returns `Err(reason)` when an active build holds an exclusive lock (`WouldBlock`).
fn try_lock_cargo_target(
    target_dir: &Path,
) -> std::result::Result<Option<CargoTargetLockGuard>, String> {
    let lock_path = target_dir.join(".cargo-lock");
    let file = match std::fs::File::open(&lock_path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(format!("opening {}: {err}", lock_path.display()));
        }
    };
    match file.try_lock_shared() {
        Ok(()) => Ok(Some(CargoTargetLockGuard(file))),
        Err(std::fs::TryLockError::WouldBlock) => Err(format!(
            "{} is exclusively locked by an active cargo build",
            lock_path.display()
        )),
        Err(std::fs::TryLockError::Error(err)) => {
            Err(format!("locking {}: {err}", lock_path.display()))
        }
    }
}

#[cfg(target_os = "macos")]
async fn is_apfs_path(path: &Path) -> Result<bool> {
    let child = tokio::process::Command::new("df")
        .args(["-T", "apfs"])
        .arg(path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env("LC_ALL", "C")
        .kill_on_drop(true)
        .spawn()
        .context("spawning df -T apfs")?;
    let out = tokio::time::timeout(LOCAL.limit, child.wait_with_output())
        .await
        .context("df -T apfs timed out")?
        .context("waiting for df -T apfs")?;
    Ok(out.status.success())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn is_cow_unsupported_stderr(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("operation not supported")
        || lower.contains("function not implemented")
        || lower.contains("invalid cross-device link")
        || lower.contains("failed to clone")
        || lower.contains("reflink")
}

#[cfg(test)]
async fn test_plain_copy_dir(src: &Path, dst: &Path) -> CowCloneOutcome {
    let Some(dst_parent) = dst.parent() else {
        return CowCloneOutcome::Failed {
            error: format!("destination {} has no parent", dst.display()),
        };
    };
    let seq = COW_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let staging = dst_parent.join(format!(".target.test-copy-{pid}-{seq}"));
    let _ = tokio::fs::remove_dir_all(&staging).await;
    let out = tokio::process::Command::new("cp")
        .args(["-a", "--"])
        .arg(src)
        .arg(&staging)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .output()
        .await;
    match out {
        Ok(out) if out.status.success() => match tokio::fs::rename(&staging, dst).await {
            Ok(()) => CowCloneOutcome::Cloned,
            Err(err) => {
                let _ = tokio::fs::remove_dir_all(&staging).await;
                CowCloneOutcome::Failed {
                    error: format!("rename staged copy: {err}"),
                }
            }
        },
        Ok(out) => {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            CowCloneOutcome::Failed {
                error: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
            }
        }
        Err(err) => {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            CowCloneOutcome::Failed {
                error: err.to_string(),
            }
        }
    }
}

/// Computes exponential backoff for transient cleanup attempt `attempts` (1-indexed),
/// starting at [`CLEANUP_ERROR_BACKOFF_FIRST`] and capped at [`CLEANUP_ERROR_BACKOFF_MAX`].
fn cleanup_retry_delay(attempts: u32) -> TimeDelta {
    let shift = attempts.saturating_sub(1).min(16);
    let secs = CLEANUP_ERROR_BACKOFF_FIRST
        .num_seconds()
        .saturating_mul(1i64 << shift)
        .min(CLEANUP_ERROR_BACKOFF_MAX.num_seconds());
    TimeDelta::seconds(secs)
}

/// Classifies a non-zero `git` cleanup failure as permanent (a structural/metadata defect
/// such as a broken `.git` gitfile, missing gitdir, or unregistered worktree directory that
/// retrying `git status` / `git worktree remove` cannot heal on its own).
fn is_permanent_cleanup_error(error: &str, worktree_path: &Path) -> bool {
    let lower = error.to_ascii_lowercase();
    if lower.contains("gitfile does not point to a valid repository")
        || lower.contains("invalid gitfile format")
        || lower.contains("not a git repository")
        || lower.contains("is not a working tree")
        || lower.contains("is not a valid git worktree")
        || lower.contains("does not point to a valid repository")
    {
        return true;
    }
    has_broken_gitfile(worktree_path)
}

/// Returns `true` when `<worktree_path>/.git` is a regular gitfile that is malformed or
/// points to a `gitdir:` target that does not exist (`NotFound` only, so permission errors
/// such as macOS TCC denials are never misclassified as permanent).
fn has_broken_gitfile(worktree_path: &Path) -> bool {
    let dot_git = worktree_path.join(".git");
    let Ok(meta) = std::fs::symlink_metadata(&dot_git) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    let Ok(raw) = std::fs::read_to_string(&dot_git) else {
        return false;
    };
    let Some(target) = raw.trim().strip_prefix("gitdir:").map(str::trim) else {
        return true;
    };
    if target.is_empty() {
        return true;
    }
    let target_path = Path::new(target);
    let resolved = if target_path.is_absolute() {
        target_path.to_path_buf()
    } else {
        worktree_path.join(target_path)
    };
    matches!(
        std::fs::symlink_metadata(&resolved),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound
    )
}

/// Whether `branch` is a daemon-created ephemeral review branch (`review/<task>...`) that
/// may be deleted locally once its worktree is cleaned up (provided it has no unique
/// unpushed commits).
fn is_ephemeral_review_branch(branch: &str) -> bool {
    branch.starts_with("review/") && valid_branch_name(branch)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BranchCleanup {
    /// Non-review branch (e.g. `task/*`): always preserved.
    PreservedNonReview,
    /// Local ref did not exist in `repo_root` (already removed).
    AlreadyAbsent,
    /// Local ephemeral `review/*` branch deleted via `git branch -D`.
    Deleted,
    /// Local `review/*` branch had commits not reachable from `base` or any remote ref;
    /// preserved so no commits are ever lost silently.
    KeptUnpushed {
        unique_commits: u64,
        head_sha: String,
    },
    /// Checking or deleting the local `review/*` branch failed; preserved and recorded.
    Failed { error: String },
}

async fn cleanup_ephemeral_review_branch(record: &WorktreeRecord) -> BranchCleanup {
    if !is_ephemeral_review_branch(&record.branch) {
        return BranchCleanup::PreservedNonReview;
    }
    if !record.repo_root.exists() {
        return BranchCleanup::Failed {
            error: format!("repo_root {} does not exist", record.repo_root.display()),
        };
    }
    let full_ref = format!("refs/heads/{}", record.branch);
    let head_sha = match git(
        &record.repo_root,
        &["rev-parse", "--verify", "--quiet", &full_ref],
        LOCAL,
    )
    .await
    {
        Ok(out) if out.ok => out.stdout.trim().to_owned(),
        Ok(out) if out.stderr.trim().is_empty() => return BranchCleanup::AlreadyAbsent,
        Ok(out) => {
            return BranchCleanup::Failed {
                error: format!("checking ref {full_ref}: {}", out.stderr.trim()),
            };
        }
        Err(err) => {
            return BranchCleanup::Failed {
                error: format!("checking ref {full_ref}: {err:#}"),
            };
        }
    };

    match count_unique_unpushed_commits(&record.repo_root, &record.base, &head_sha).await {
        Ok(0) => {}
        Ok(unique_commits) => {
            return BranchCleanup::KeptUnpushed {
                unique_commits,
                head_sha,
            };
        }
        Err(err) => {
            return BranchCleanup::Failed {
                error: format!(
                    "checking unpushed commits on {} against {}: {err:#}",
                    record.branch, record.base
                ),
            };
        }
    }

    match git(
        &record.repo_root,
        &["branch", "-D", "--", &record.branch],
        LOCAL,
    )
    .await
    {
        Ok(out) if out.ok => BranchCleanup::Deleted,
        Ok(out) => BranchCleanup::Failed {
            error: format!(
                "git branch -D {} failed: {}",
                record.branch,
                out.stderr.trim()
            ),
        },
        Err(err) => BranchCleanup::Failed {
            error: format!("git branch -D {} failed: {err:#}", record.branch),
        },
    }
}

/// Returns how many commits reachable from `head_sha` are NOT reachable from `base` (when
/// `base` resolves locally) AND NOT reachable from any remote-tracking ref (`--remotes`).
///
/// Returns `0` when the branch points at `base`, is an ancestor of `base`, or every commit on
/// it is already present on a remote ref.
async fn count_unique_unpushed_commits(
    repo_root: &Path,
    base: &str,
    head_sha: &str,
) -> Result<u64> {
    if valid_branch_name(base) {
        let base_commit_ref = format!("{base}^{{commit}}");
        let base_out = git(
            repo_root,
            &["rev-parse", "--verify", "--quiet", &base_commit_ref],
            LOCAL,
        )
        .await?;
        if base_out.ok {
            let base_sha = base_out.stdout.trim();
            if base_sha == head_sha {
                return Ok(0);
            }
            return git_rev_list_count(
                repo_root,
                &[
                    "rev-list",
                    "--count",
                    head_sha,
                    "--not",
                    base_sha,
                    "--remotes",
                ],
            )
            .await;
        }
        if !base_out.stderr.trim().is_empty() {
            bail!("resolving base ref {base}: {}", base_out.stderr.trim());
        }
    }

    // `base` no longer exists (e.g. remote PR branch deleted/pruned after merge): check
    // whether all commits are already present on a remote ref.
    git_rev_list_count(
        repo_root,
        &["rev-list", "--count", head_sha, "--not", "--remotes"],
    )
    .await
}

/// Counts commits reachable from `head_sha` that are NOT already held by `origin` (when
/// `origin` has any remote-tracking ref), or by `base` / local `main` / `master` when the
/// repository has no `origin` remote refs at all.
async fn count_unpushed_worker_commits(
    repo_root: &Path,
    base: Option<&str>,
    head_sha: &str,
) -> Result<u64> {
    let origin_refs = git(
        repo_root,
        &["for-each-ref", "--count=1", "refs/remotes/origin"],
        LOCAL,
    )
    .await?;
    if !origin_refs.ok {
        bail!(
            "checking origin refs in {}: {}",
            repo_root.display(),
            origin_refs.stderr.trim()
        );
    }
    if !origin_refs.stdout.trim().is_empty() {
        return git_rev_list_count(
            repo_root,
            &["rev-list", "--count", head_sha, "--not", "--remotes=origin"],
        )
        .await;
    }

    // Local-only repository with no `origin` remote refs: compare against `base` or local
    // default branch (`main` / `master`).
    let candidates: Vec<&str> = base
        .filter(|b| valid_branch_name(b))
        .into_iter()
        .chain(["refs/heads/main", "refs/heads/master"])
        .collect();
    for candidate in candidates {
        let commit_ref = format!("{candidate}^{{commit}}");
        let out = git(
            repo_root,
            &["rev-parse", "--verify", "--quiet", &commit_ref],
            LOCAL,
        )
        .await?;
        if out.ok {
            let base_sha = out.stdout.trim();
            if base_sha == head_sha {
                return Ok(0);
            }
            return git_rev_list_count(
                repo_root,
                &["rev-list", "--count", head_sha, "--not", base_sha],
            )
            .await;
        }
        if !out.stderr.trim().is_empty() {
            bail!("resolving base ref {candidate}: {}", out.stderr.trim());
        }
    }
    bail!(
        "could not verify branch tip {head_sha}: repository {} has no origin or default branch ref",
        repo_root.display()
    )
}

async fn git_rev_list_count(repo_root: &Path, args: &[&str]) -> Result<u64> {
    let out = git(repo_root, args, LOCAL).await?;
    if !out.ok {
        bail!("git {} failed: {}", args.join(" "), out.stderr.trim());
    }
    out.stdout.trim().parse::<u64>().with_context(|| {
        format!(
            "parsing git {} output {:?}",
            args.join(" "),
            out.stdout.trim()
        )
    })
}

/// Returns `true` when `s` is an 8-digit `YYYYMMDD` date and 6-digit `HHMMSS` time separated
/// by `-` (15 ASCII bytes total, with plausible month/day/clock ranges).
fn is_compact_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 15 || b[8] != b'-' {
        return false;
    }
    if !b[..8].iter().all(u8::is_ascii_digit) || !b[9..].iter().all(u8::is_ascii_digit) {
        return false;
    }
    let month: u32 = s[4..6].parse().unwrap_or(0);
    let day: u32 = s[6..8].parse().unwrap_or(0);
    let hour: u32 = s[9..11].parse().unwrap_or(99);
    let minute: u32 = s[11..13].parse().unwrap_or(99);
    let second: u32 = s[13..15].parse().unwrap_or(99);
    (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour <= 23
        && minute <= 59
        && second <= 59
}

/// Strips a single trailing `-YYYYMMDD-HHMMSS` from `s` when the remaining stem is non-empty
/// and does not end with `/`.
fn strip_trailing_timestamp(s: &str) -> Option<&str> {
    if s.len() <= 16 || !s.is_char_boundary(s.len() - 16) {
        return None;
    }
    let (stem, suffix) = s.split_at(s.len() - 16);
    (suffix.starts_with('-') && is_compact_timestamp(&suffix[1..]) && !stem.ends_with('/'))
        .then_some(stem)
}

/// Strips one trailing `-YYYYMMDD-HHMMSS` or `-YYYYMMDD-HHMMSS-N` disambiguation suffix from
/// `name` when the remaining stem is non-empty and does not end with `/`.
fn strip_one_timestamp_suffix(name: &str) -> &str {
    if let Some(stem) = strip_trailing_timestamp(name) {
        return stem;
    }
    if let Some((before_counter, counter)) = name.rsplit_once('-')
        && !counter.is_empty()
        && counter.bytes().all(|b| b.is_ascii_digit())
        && let Some(stem) = strip_trailing_timestamp(before_counter)
    {
        return stem;
    }
    name
}

/// Strips all trailing `-YYYYMMDD-HHMMSS` (and optional `-N` collision counter) suffixes so
/// repeated retries never nest disambiguation timestamps (for example
/// `review/agent-board-818-20261127-120129-20261127-120129-8` normalizes to
/// `review/agent-board-818`).
fn strip_timestamp_suffix(mut name: &str) -> &str {
    loop {
        let stripped = strip_one_timestamp_suffix(name);
        if stripped.len() == name.len() {
            return name;
        }
        name = stripped;
    }
}

/// Returns `branch`, or `<stem>-YYYYMMDD-HHMMSS` (with an incrementing `-2..=100` numeric
/// suffix if needed) when `branch` already exists in `project`, where `<stem>` strips any
/// existing `-YYYYMMDD-HHMMSS(-N)` disambiguation suffix so retries never nest timestamps.
async fn unique_branch(project: &Path, branch: String, now: Timestamp) -> Result<String> {
    if !has_ref(project, &format!("refs/heads/{branch}")).await? {
        return Ok(branch);
    }
    let stem = strip_timestamp_suffix(&branch);
    let stamped = format!("{stem}-{}", now.format("%Y%m%d-%H%M%S"));
    if !has_ref(project, &format!("refs/heads/{stamped}")).await? {
        return Ok(stamped);
    }
    for n in 2..=100u32 {
        let candidate = format!("{stamped}-{n}");
        if !has_ref(project, &format!("refs/heads/{candidate}")).await? {
            return Ok(candidate);
        }
    }
    bail!(
        "could not pick a free branch name for {branch} in {} at {now}",
        project.display()
    )
}

/// Picks a globally unique `(record_id, path)` pair scoped by `repo_slug` under `base_dir`,
/// checking both the filesystem and `store` so neither a dirty directory on disk nor an
/// existing store record for another repository can ever be overwritten.
fn unique_worktree_entry(
    store: &Arc<dyn WorktreeStore>,
    repo_slug: &str,
    base_dir: &Path,
    id: &str,
    now: Timestamp,
) -> Result<(String, PathBuf)> {
    let seg = safe_segment(id);
    let first_id = format!("{repo_slug}/{seg}");
    let first_path = base_dir.join(&seg);
    if !first_path.exists() && store.get(&first_id)?.is_none() {
        return Ok((first_id, first_path));
    }
    let stem = strip_timestamp_suffix(&seg);
    let stamped = format!("{stem}-{}", now.format("%Y%m%d-%H%M%S"));
    let second_id = format!("{repo_slug}/{stamped}");
    let second_path = base_dir.join(&stamped);
    if !second_path.exists() && store.get(&second_id)?.is_none() {
        return Ok((second_id, second_path));
    }
    for n in 2..=100u32 {
        let candidate = format!("{stamped}-{n}");
        let candidate_id = format!("{repo_slug}/{candidate}");
        let path = base_dir.join(&candidate);
        if !path.exists() && store.get(&candidate_id)?.is_none() {
            return Ok((candidate_id, path));
        }
    }
    bail!(
        "could not pick a free worktree directory for {id:?} under {}",
        base_dir.display()
    )
}

/// Extracts the trailing run/entry segment from a daemon-managed worktree id
/// (`"<repo-slug>/<run-id>"` -> `"<run-id>"`).
pub fn worktree_run_id(worktree_id: &str) -> Option<&str> {
    let seg = worktree_id.rsplit('/').next()?;
    (!seg.is_empty()).then_some(seg)
}

/// Extracts the base run id from a daemon-managed worktree id, stripping any
/// `-YYYYMMDD-HHMMSS(-N)` collision suffix added by [`unique_worktree_entry`].
pub fn worktree_run_id_base(worktree_id: &str) -> Option<&str> {
    let seg = worktree_run_id(worktree_id)?;
    let base = strip_timestamp_suffix(seg);
    (!base.is_empty()).then_some(base)
}

/// If `branch` follows the `review/<task-id>` naming convention (with optional
/// `-YYYYMMDD-HHMMSS(-N)` collision suffixes), returns that [`TaskId`].
pub fn review_branch_task_id(branch: &str) -> Option<TaskId> {
    let rest = branch.strip_prefix("review/")?;
    let segment = rest.split('/').next().unwrap_or(rest);
    let candidate = strip_timestamp_suffix(segment);
    candidate.parse::<TaskId>().ok()
}

fn append_bounded(buf: &mut String, text: &str, max_bytes: usize) {
    if buf.len() >= max_bytes {
        return;
    }
    let remaining = max_bytes - buf.len();
    if text.len() <= remaining {
        buf.push_str(text);
        return;
    }
    let mut end = remaining;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    buf.push_str(&text[..end]);
    buf.push_str("\n# ... truncated at archive size budget ...\n");
}

fn is_build_artifact_rel_path(rel: &str) -> bool {
    Path::new(rel).components().any(|comp| {
        matches!(
            comp,
            Component::Normal(name)
                if matches!(
                    name.to_str(),
                    Some(
                        "target"
                            | "node_modules"
                            | "__pycache__"
                            | ".venv"
                            | ".next"
                            | ".turbo"
                            | "dist"
                            | "build"
                            | ".git"
                    )
                )
        )
    })
}

/// The branch the worker of `task` runs on when it is free.
pub fn worker_branch(task: &TaskId) -> String {
    format!("task/{task}")
}

/// If `branch` follows the `task/<task-id>` naming convention (with optional
/// `-YYYYMMDD-HHMMSS(-N)` collision suffixes or a `/...` or `-<label>` suffix after
/// `<task-id>`), returns that [`TaskId`]. Non-task branches such as `main`, `feat/foo`, or
/// `task/deploy` return `None`.
pub fn task_branch_id(branch: &str) -> Option<TaskId> {
    let rest = branch.strip_prefix("task/")?;
    let segment = rest.split('/').next().unwrap_or(rest);
    let mut candidate = strip_timestamp_suffix(segment);
    loop {
        if let Ok(id) = candidate.parse::<TaskId>() {
            return Some(id);
        }
        let (prefix, tail) = candidate.rsplit_once('-')?;
        if tail.is_empty() || tail.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        candidate = prefix;
    }
}

/// The worktree to start the worker of `task` in; `None` when `project` is not the top of a
/// git repository, so the thread runs in the folder itself.
pub async fn worker_worktree(
    project: &Path,
    task: &TaskId,
    now: Timestamp,
) -> Result<Option<NewWorktree>> {
    worker_worktree_with_base(project, task, None, now).await
}

/// Like [`worker_worktree`], starting from `base_branch` (fetched as `origin/<base_branch>`
/// when configured) instead of `origin/HEAD`.
pub async fn worker_worktree_with_base(
    project: &Path,
    task: &TaskId,
    base_branch: Option<&str>,
    now: Timestamp,
) -> Result<Option<NewWorktree>> {
    new_worktree_with_base(project, worker_branch(task), base_branch, now).await
}

/// What existing branch [`worker_worktree_with_target`] should try to fetch from `origin`
/// before falling back to the repository's configured working branch or default base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerTarget<'a> {
    /// An open same-repo pull request's head branch.
    PullRequest(&'a str),
    /// Candidate remote task branches (for example a previously noted worker branch and/or
    /// `task/<id>`) when no pull request is recorded yet (and not `pr: none`).
    TaskBranches(&'a [String]),
    /// No existing PR or remote task branch should be reused (for example `pr: none`, a
    /// merged/closed/cross-repository/invalid PR, or a fresh start on the default base).
    None,
}

/// How [`worker_worktree_with_target`] chose its worktree's base ref.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerBase {
    /// Started on the open pull request's head branch (`origin/<head>`).
    PullRequest,
    /// Started on an existing remote task branch (`origin/<branch>`).
    TaskBranch,
    /// Fell back to the repository's configured working branch or default base.
    DefaultBase,
}

/// The worktree prepared for a worker, and how its base ref was chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerWorktree {
    pub worktree: NewWorktree,
    pub source: WorkerBase,
    /// Fetch failure message when fetching an existing PR/task branch (or default base)
    /// failed, whether worktree setup reused an existing local `origin/<head>` tracking ref
    /// or fell back to `default_base`.
    pub fetch_error: Option<String>,
}

/// Like [`worker_worktree_with_base`], first trying `target` (an open same-repo PR head
/// branch or an existing remote task branch on `origin`) so reopened tasks keep their prior
/// commits instead of starting over from the default base.
///
/// If fetching the existing PR/task branch fails, logs a `tracing::warn!` and falls back to
/// an existing local `origin/<head>` remote-tracking ref when present, or otherwise to
/// `base_branch` / `default_base`.
pub async fn worker_worktree_with_target(
    project: &Path,
    task: &TaskId,
    target: WorkerTarget<'_>,
    base_branch: Option<&str>,
    now: Timestamp,
) -> Result<Option<WorkerWorktree>> {
    if !is_repo_top(project).await? {
        return Ok(None);
    }
    match target {
        WorkerTarget::PullRequest(head) => {
            if !valid_branch_name(head) {
                let err = format!("invalid PR head branch name {head:?}");
                tracing::warn!("{err} for {task}; falling back to default base");
                let (base, _) = resolve_base_with_fetch(project, base_branch).await?;
                let branch = unique_branch(project, worker_branch(task), now).await?;
                return Ok(Some(WorkerWorktree {
                    worktree: NewWorktree { base, branch },
                    source: WorkerBase::DefaultBase,
                    fetch_error: Some(err),
                }));
            }
            let remote_ref = format!("origin/{head}");
            let remote_full = format!("refs/remotes/origin/{head}");
            let refspec = format!("+refs/heads/{head}:{remote_full}");
            let err = match git(project, &["fetch", "--quiet", "origin", &refspec], FETCH).await {
                Ok(out) if out.ok => {
                    if has_ref(project, &remote_full).await? {
                        let branch = unique_branch(project, worker_branch(task), now).await?;
                        return Ok(Some(WorkerWorktree {
                            worktree: NewWorktree {
                                base: remote_ref,
                                branch,
                            },
                            source: WorkerBase::PullRequest,
                            fetch_error: None,
                        }));
                    }
                    format!(
                        "fetching {remote_ref} in {} succeeded without creating {remote_full}",
                        project.display()
                    )
                }
                Ok(out) => format!(
                    "fetching {remote_ref} in {}: {}",
                    project.display(),
                    out.stderr.trim()
                ),
                Err(err) => format!("fetching {remote_ref} in {}: {err:#}", project.display()),
            };
            if has_ref(project, &remote_full).await? {
                tracing::warn!(
                    "{err}; starting worker for {task} from existing local {remote_ref}"
                );
                let branch = unique_branch(project, worker_branch(task), now).await?;
                return Ok(Some(WorkerWorktree {
                    worktree: NewWorktree {
                        base: remote_ref,
                        branch,
                    },
                    source: WorkerBase::PullRequest,
                    fetch_error: Some(err),
                }));
            }
            tracing::warn!("{err}; falling back to default base for {task}");
            let (base, _) = resolve_base_with_fetch(project, base_branch).await?;
            let branch = unique_branch(project, worker_branch(task), now).await?;
            Ok(Some(WorkerWorktree {
                worktree: NewWorktree { base, branch },
                source: WorkerBase::DefaultBase,
                fetch_error: Some(err),
            }))
        }
        WorkerTarget::TaskBranches(candidates) => {
            let mut seen = BTreeSet::new();
            let valid_candidates: Vec<&str> = candidates
                .iter()
                .map(String::as_str)
                .filter(|name| valid_branch_name(name) && seen.insert(*name))
                .collect();
            if !valid_candidates.is_empty() && has_origin_remote(project).await? {
                for (idx, head) in valid_candidates.iter().enumerate() {
                    let remote_ref = format!("origin/{head}");
                    let remote_full = format!("refs/remotes/origin/{head}");
                    let refspec = format!("+refs/heads/{head}:{remote_full}");
                    let err = match git(project, &["fetch", "--quiet", "origin", &refspec], FETCH)
                        .await
                    {
                        Ok(out) if out.ok => {
                            if has_ref(project, &remote_full).await? {
                                let branch =
                                    unique_branch(project, worker_branch(task), now).await?;
                                return Ok(Some(WorkerWorktree {
                                    worktree: NewWorktree {
                                        base: remote_ref,
                                        branch,
                                    },
                                    source: WorkerBase::TaskBranch,
                                    fetch_error: None,
                                }));
                            }
                            format!(
                                "fetching {remote_ref} in {} succeeded without creating {remote_full}",
                                project.display()
                            )
                        }
                        Ok(out) if is_missing_remote_ref(&out.stderr) => {
                            continue;
                        }
                        Ok(out) => format!(
                            "fetching {remote_ref} in {}: {}",
                            project.display(),
                            out.stderr.trim()
                        ),
                        Err(err) => {
                            format!("fetching {remote_ref} in {}: {err:#}", project.display())
                        }
                    };
                    // Remote fetch failed for a reason other than the ref not existing (e.g.
                    // offline/broken remote or timeout). Reuse an existing local remote-tracking
                    // ref for this or any remaining candidate rather than silently discarding
                    // prior work or triggering another slow fetch against the same remote.
                    for fallback_head in &valid_candidates[idx..] {
                        let fallback_full = format!("refs/remotes/origin/{fallback_head}");
                        if has_ref(project, &fallback_full).await? {
                            let fallback_ref = format!("origin/{fallback_head}");
                            tracing::warn!(
                                "{err}; starting worker for {task} from existing local {fallback_ref}"
                            );
                            let branch = unique_branch(project, worker_branch(task), now).await?;
                            return Ok(Some(WorkerWorktree {
                                worktree: NewWorktree {
                                    base: fallback_ref,
                                    branch,
                                },
                                source: WorkerBase::TaskBranch,
                                fetch_error: Some(err),
                            }));
                        }
                    }
                    tracing::warn!("{err}; falling back to default base for {task}");
                    let (base, _) = resolve_base_with_fetch(project, base_branch).await?;
                    let branch = unique_branch(project, worker_branch(task), now).await?;
                    return Ok(Some(WorkerWorktree {
                        worktree: NewWorktree { base, branch },
                        source: WorkerBase::DefaultBase,
                        fetch_error: Some(err),
                    }));
                }
            }
            let (base, default_fetch_error) = resolve_base_with_fetch(project, base_branch).await?;
            let branch = unique_branch(project, worker_branch(task), now).await?;
            Ok(Some(WorkerWorktree {
                worktree: NewWorktree { base, branch },
                source: WorkerBase::DefaultBase,
                fetch_error: default_fetch_error,
            }))
        }
        WorkerTarget::None => {
            let (base, default_fetch_error) = resolve_base_with_fetch(project, base_branch).await?;
            let branch = unique_branch(project, worker_branch(task), now).await?;
            Ok(Some(WorkerWorktree {
                worktree: NewWorktree { base, branch },
                source: WorkerBase::DefaultBase,
                fetch_error: default_fetch_error,
            }))
        }
    }
}

/// The branch the review judge of `task` runs on when it is free.
pub fn review_branch(task: &TaskId) -> String {
    format!("review/{task}")
}

/// What branch [`review_worktree`] should try to fetch from `origin` before falling back
/// to the repository's default base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewTarget<'a> {
    /// The pull request's head branch (or its base branch when already merged).
    PullRequest(&'a str),
    /// The worker's task branch (`task/<id>` or its time-suffixed form) when no pull
    /// request is recorded yet.
    TaskBranch(&'a str),
    /// No branch to fetch (for example, `pr: none`, an open fork PR, or a failed PR read).
    None,
}

/// How [`review_worktree`] chose its worktree's base ref.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewBase {
    /// Started on the requested pull request head (or base branch for a merged PR).
    PullRequest,
    /// Started on the worker's task branch fetched from `origin`.
    TaskBranch,
    /// Fell back to the repository's default base because no PR head or task branch
    /// resolved.
    DefaultBase,
}

/// The worktree prepared for a review judge, and how its base ref was chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewWorktree {
    pub worktree: NewWorktree,
    pub source: ReviewBase,
    /// Why a requested branch could not be fetched, when `source` fell back to
    /// [`ReviewBase::DefaultBase`].
    pub fetch_error: Option<String>,
}

/// Whether `name` is a safe git branch name to use in a fetch refspec.
pub(crate) fn valid_branch_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && !name.starts_with('/')
        && !name.ends_with('/')
        && !name.contains("..")
        && !name.contains(':')
        && !name.contains("@{")
        && !name.chars().any(|c| {
            c.is_whitespace() || c.is_control() || matches!(c, '~' | '^' | '?' | '*' | '[' | '\\')
        })
}

/// The worktree to start the review judge of `task` in, as [`worker_worktree`]: on
/// `target`, fetched from `origin`, or on the repository's default base when no target was
/// given or fetching it failed (recorded in [`ReviewWorktree::source`] and
/// [`ReviewWorktree::fetch_error`]).
pub async fn review_worktree(
    project: &Path,
    task: &TaskId,
    target: ReviewTarget<'_>,
    now: Timestamp,
) -> Result<Option<ReviewWorktree>> {
    review_worktree_with_base(project, task, target, None, now).await
}

/// Like [`review_worktree`], using `base_branch` as the default fallback base when set.
pub async fn review_worktree_with_base(
    project: &Path,
    task: &TaskId,
    target: ReviewTarget<'_>,
    base_branch: Option<&str>,
    now: Timestamp,
) -> Result<Option<ReviewWorktree>> {
    let Some((mut worktree, default_fetch_error)) =
        new_worktree_with_fetch(project, review_branch(task), base_branch, now).await?
    else {
        return Ok(None);
    };
    let (head, resolved_source) = match target {
        ReviewTarget::PullRequest(head) => (head, ReviewBase::PullRequest),
        ReviewTarget::TaskBranch(head) => (head, ReviewBase::TaskBranch),
        ReviewTarget::None => {
            return Ok(Some(ReviewWorktree {
                worktree,
                source: ReviewBase::DefaultBase,
                fetch_error: default_fetch_error,
            }));
        }
    };
    if !valid_branch_name(head) {
        return Ok(Some(ReviewWorktree {
            worktree,
            source: ReviewBase::DefaultBase,
            fetch_error: Some(format!("invalid branch name {head:?}")),
        }));
    }
    let remote_ref = format!("origin/{head}");
    // Skip a second fetch when `default_base` already fetched the same `origin/<head>`,
    // surfacing any fetch failure so callers know the local ref may be stale.
    if worktree.base == remote_ref {
        let source = if default_fetch_error.is_some() {
            ReviewBase::DefaultBase
        } else {
            resolved_source
        };
        return Ok(Some(ReviewWorktree {
            worktree,
            source,
            fetch_error: default_fetch_error,
        }));
    }
    let refspec = format!("+refs/heads/{head}:refs/remotes/origin/{head}");
    match git(project, &["fetch", "--quiet", "origin", &refspec], FETCH).await {
        Ok(out) if out.ok => {
            worktree.base = remote_ref;
            Ok(Some(ReviewWorktree {
                worktree,
                source: resolved_source,
                fetch_error: None,
            }))
        }
        Ok(out) => Ok(Some(ReviewWorktree {
            worktree,
            source: ReviewBase::DefaultBase,
            fetch_error: Some(format!(
                "fetching {head} in {}: {}",
                project.display(),
                out.stderr.trim()
            )),
        })),
        Err(err) => Ok(Some(ReviewWorktree {
            worktree,
            source: ReviewBase::DefaultBase,
            fetch_error: Some(format!("fetching {head} in {}: {err:#}", project.display())),
        })),
    }
}

/// A worktree on `branch`, or on `branch` with the time when that one exists, from
/// `base_branch` (or the repository's default branch when `None`); `None` when `project` is
/// not the top of a git repository.
async fn new_worktree_with_base(
    project: &Path,
    branch: String,
    base_branch: Option<&str>,
    now: Timestamp,
) -> Result<Option<NewWorktree>> {
    Ok(new_worktree_with_fetch(project, branch, base_branch, now)
        .await?
        .map(|(wt, _)| wt))
}

async fn new_worktree_with_fetch(
    project: &Path,
    branch: String,
    base_branch: Option<&str>,
    now: Timestamp,
) -> Result<Option<(NewWorktree, Option<String>)>> {
    if !is_repo_top(project).await? {
        return Ok(None);
    }
    let (base, fetch_error) = resolve_base_with_fetch(project, base_branch).await?;
    let branch = unique_branch(project, branch, now).await?;
    Ok(Some((NewWorktree { base, branch }, fetch_error)))
}

/// Whether `project` is the top folder of a git work tree. A folder that does not exist is
/// not (T3 then reports the missing project), nor is one nested in another repository.
/// git answers, with a link followed as git follows it, so a folder macOS holds for a
/// prompt or refused fails here with the privacy hint instead of passing as no
/// repository, and nothing is left waiting on it once the command is stopped. Only where
/// git finds no repository is `.git` read as well.
pub(crate) async fn is_repo_top(project: &Path) -> Result<bool> {
    let out = git(
        project,
        &["rev-parse", "--is-inside-work-tree", "--show-prefix"],
        LOCAL,
    )
    .await?;
    if !out.ok {
        if folder_missing(&out.stderr) {
            return Ok(false);
        }
        if out.stderr.contains("not a git repository") {
            // git says the same when macOS refuses it `.git`: it then looks in the folders
            // above and finds no repository.
            let git_dir = project.join(".git");
            let probe = tokio::time::timeout(PROBE, tokio::fs::metadata(&git_dir)).await;
            let Some(refused) = git_dir_refused(probe) else {
                return Ok(false);
            };
            let hint = privacy_hint_for(project).await;
            let detail = format!("cannot read {}: {refused}{hint}", git_dir.display());
            if !hint.is_empty() {
                return Err(PrivacyRefusal {
                    project: project.to_path_buf(),
                    detail,
                }
                .into());
            }
            bail!("{detail}");
        }
        bail!(
            "git rev-parse failed in {}: {}",
            project.display(),
            out.stderr.trim()
        );
    }
    // `true` and an empty prefix at the top; `false` inside `.git`.
    let mut lines = out.stdout.lines();
    Ok(lines.next() == Some("true") && lines.next().is_none_or(str::is_empty))
}

/// How long the read of `.git` may take; macOS holds it with no end while a prompt is open.
const PROBE: Duration = Duration::from_secs(1);

/// Whether git failed because the folder it was sent to does not exist. Both parts are
/// needed: other failures name a missing file too.
fn folder_missing(stderr: &str) -> bool {
    stderr.contains("cannot change to") && stderr.contains("No such file or directory")
}

/// Why the read of `.git` shows a folder kept from board, from that read's result under
/// its timeout; `None` when `.git` is not there or is something git does not take.
fn git_dir_refused(
    probe: Result<std::io::Result<std::fs::Metadata>, tokio::time::error::Elapsed>,
) -> Option<String> {
    match probe {
        Ok(Err(err))
            if matches!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Interrupted
            ) =>
        {
            Some(err.to_string())
        }
        Ok(_) => None,
        Err(_) => Some(format!("no answer in {}s", PROBE.as_secs())),
    }
}

/// Resolves an explicit `base_branch` override (fetched from `origin` when a remote exists,
/// falling back to a local branch), or delegates to [`default_base_with_fetch`] when `None`.
async fn resolve_base_with_fetch(
    project: &Path,
    base_branch: Option<&str>,
) -> Result<(String, Option<String>)> {
    let Some(raw) = base_branch.map(str::trim).filter(|s| !s.is_empty()) else {
        return default_base_with_fetch(project).await;
    };
    let name = raw.strip_prefix("origin/").unwrap_or(raw);
    if !valid_branch_name(name) {
        bail!("invalid configured base branch {raw:?}");
    }
    let remote_ref = format!("origin/{name}");
    let remote_full = format!("refs/remotes/origin/{name}");
    let local_full = format!("refs/heads/{name}");
    let refspec = format!("+refs/heads/{name}:{remote_full}");
    let mut fetch_error = None;
    match git(project, &["fetch", "--quiet", "origin", &refspec], FETCH).await {
        Ok(out) if out.ok => {
            if has_ref(project, &remote_full).await? {
                return Ok((remote_ref, None));
            }
        }
        Ok(out) => {
            let err = format!(
                "fetching {remote_ref} in {}: {}",
                project.display(),
                out.stderr.trim()
            );
            tracing::warn!("{err}; checking local ref");
            fetch_error = Some(err);
        }
        Err(err) => {
            let msg = format!("fetching {remote_ref} in {}: {err:#}", project.display());
            tracing::warn!("{msg}; checking local ref");
            fetch_error = Some(msg);
        }
    }
    if has_ref(project, &remote_full).await? {
        return Ok((remote_ref, fetch_error));
    }
    if has_ref(project, &local_full).await? {
        return Ok((name.to_owned(), fetch_error));
    }
    bail!(
        "configured base branch {name:?} does not exist in {} (neither {remote_ref} nor local {name})",
        project.display()
    );
}

/// The ref new worktrees start from, fetched first when it is a remote branch:
/// the remote's default branch (`origin/HEAD`), else the first of `origin/main`,
/// `origin/master`, `main` and `master` that exists. Returns any fetch error so callers
/// that require fresh remote state (such as after-merge reviews) can warn.
async fn default_base_with_fetch(project: &Path) -> Result<(String, Option<String>)> {
    let head = git(
        project,
        &[
            "symbolic-ref",
            "--quiet",
            "--short",
            "refs/remotes/origin/HEAD",
        ],
        LOCAL,
    )
    .await?;
    let mut base = head
        .ok
        .then(|| head.stdout.trim().to_owned())
        .filter(|b| !b.is_empty());
    if base.is_none() {
        for candidate in ["origin/main", "origin/master", "main", "master"] {
            let full = match candidate.strip_prefix("origin/") {
                Some(name) => format!("refs/remotes/origin/{name}"),
                None => format!("refs/heads/{candidate}"),
            };
            if has_ref(project, &full).await? {
                base = Some(candidate.to_owned());
                break;
            }
        }
    }
    let Some(base) = base else {
        bail!(
            "{} has no origin/HEAD, origin/main, origin/master, main or master to start new worktrees from; set origin/HEAD (git remote set-head origin --auto)",
            project.display()
        );
    };
    let mut fetch_error = None;
    if let Some(name) = base.strip_prefix("origin/") {
        // A stale remote branch would start the thread, and its children, on old code.
        match git(project, &["fetch", "--quiet", "origin", name], FETCH).await {
            Ok(out) if out.ok => {}
            Ok(out) => {
                let err = format!(
                    "fetching {base} in {}: {}",
                    project.display(),
                    out.stderr.trim()
                );
                tracing::warn!("{err}; starting from the local copy");
                fetch_error = Some(err);
            }
            Err(err) => {
                let msg = format!("fetching {base} in {}: {err:#}", project.display());
                tracing::warn!("{msg}; starting from the local copy");
                fetch_error = Some(msg);
            }
        }
    }
    Ok((base, fetch_error))
}

async fn has_ref(project: &Path, full: &str) -> Result<bool> {
    let out = git(project, &["rev-parse", "--verify", "--quiet", full], LOCAL).await?;
    Ok(out.ok)
}

async fn has_origin_remote(project: &Path) -> Result<bool> {
    let out = git(project, &["remote", "get-url", "origin"], LOCAL).await?;
    Ok(out.ok)
}

/// Whether `git fetch` failed solely because the requested ref does not exist on the remote
/// (`LC_ALL=C` is forced by [`git`]).
fn is_missing_remote_ref(stderr: &str) -> bool {
    stderr.contains("couldn't find remote ref")
}

struct GitOutput {
    ok: bool,
    stdout: String,
    stderr: String,
}

/// Runs `git -C <project> <args>` and returns its output, stopping it after `wait.limit`.
async fn git(project: &Path, args: &[&str], wait: Wait) -> Result<GitOutput> {
    let child = tokio::process::Command::new("git")
        .arg("--no-optional-locks")
        .arg("-C")
        .arg(project)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // English messages, which `is_repo_top` reads.
        .env("LC_ALL", "C")
        .kill_on_drop(true)
        .spawn()
        .context("running git")?;
    let Ok(out) = tokio::time::timeout(wait.limit, child.wait_with_output()).await else {
        if wait.on_folder {
            let hint = privacy_hint_for(project).await;
            if !hint.is_empty() {
                let detail = format!(
                    "git {} timed out in {}{hint}",
                    args.join(" "),
                    project.display()
                );
                return Err(PrivacyRefusal {
                    project: project.to_path_buf(),
                    detail,
                }
                .into());
            }
        }
        bail!("git {} timed out in {}", args.join(" "), project.display());
    };
    let out = out.context("running git")?;
    let ok = out.status.success();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    if cfg!(target_os = "macos")
        && let Some(refusal) = classify_denied_with_home(
            dirs::home_dir().as_deref(),
            project,
            args,
            wait,
            ok,
            &stderr,
        )
        .await
    {
        return Err(refusal.into());
    }
    Ok(GitOutput {
        ok,
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr,
    })
}

/// Whether git failed on a folder macOS TCC denied or interrupted, as it does once the user
/// refused the privacy prompt (`Operation not permitted`) or after replacing the `board`
/// binary with a new ad-hoc code signature (`Interrupted system call` / `EINTR` while macOS
/// holds/interrupts syscalls in a protected folder). Not for a fetch: the commands before it
/// read the folder, so there the message is about something else, such as the network.
fn denied(wait: Wait, ok: bool, stderr: &str) -> bool {
    wait.on_folder
        && !ok
        && (stderr.contains("Operation not permitted")
            || stderr.contains("Interrupted system call"))
}

/// Classifies a non-zero `git` failure in `project` (using `home` as the user's home folder)
/// as a macOS TCC [`PrivacyRefusal`] when `wait.on_folder` is set, `stderr` indicates a TCC
/// denial (`Operation not permitted`) or interruption (`Interrupted system call`), and
/// `project` (following symlinks safely) lies inside a protected folder.
async fn classify_denied_with_home(
    home: Option<&Path>,
    project: &Path,
    args: &[&str],
    wait: Wait,
    ok: bool,
    stderr: &str,
) -> Option<PrivacyRefusal> {
    if !denied(wait, ok, stderr) {
        return None;
    }
    let hint = hint_through_links(home, project).await?;
    let detail = format!(
        "git {} failed in {}: {}{hint}",
        args.join(" "),
        project.display(),
        stderr.trim()
    );
    Some(PrivacyRefusal {
        project: project.to_path_buf(),
        detail,
    })
}

/// [`privacy_hint`] for `project` on this Mac.
async fn privacy_hint_for(project: &Path) -> &'static str {
    if !cfg!(target_os = "macos") {
        return "";
    }
    hint_through_links(dirs::home_dir().as_deref(), project)
        .await
        .unwrap_or_default()
}

/// [`privacy_hint`] for `project` with its links followed, so a link to a protected folder
/// counts as one. The path is read one folder at a time from the root and the hint checked
/// before each read, so nothing inside a protected folder is read: that read would wait on
/// the same prompt. A read that takes over a second gives up.
async fn hint_through_links(home: Option<&Path>, project: &Path) -> Option<&'static str> {
    const MAX_LINKS: usize = 16;
    let mut path = project.to_path_buf();
    for _ in 0..=MAX_LINKS {
        let parts: Vec<Component> = path.components().collect();
        let mut prefix = PathBuf::new();
        let mut next = None;
        for (i, part) in parts.iter().enumerate() {
            match part {
                Component::CurDir => continue,
                // `prefix` has no links, so going up is going to its parent.
                Component::ParentDir => {
                    prefix.pop();
                    continue;
                }
                Component::Normal(_) => prefix.push(part),
                Component::RootDir | Component::Prefix(_) => {
                    prefix.push(part);
                    continue;
                }
            }
            if let Some(hint) = privacy_hint(home, &prefix) {
                return Some(hint);
            }
            let read = tokio::time::timeout(Duration::from_secs(1), tokio::fs::read_link(&prefix));
            match read.await {
                Ok(Ok(target)) => {
                    let mut resolved = prefix.parent().unwrap_or(&prefix).join(target);
                    resolved.extend(&parts[i + 1..]);
                    next = Some(resolved);
                    break;
                }
                // Not a link, or not there.
                Ok(Err(_)) => {}
                Err(_) => return None,
            }
        }
        path = next?;
    }
    None
}

/// What a git timeout or denial in `project` adds on macOS when the folder is one macOS
/// protects: there git waits, with no end, until the user answers the privacy prompt for
/// board, and is denied once they refused it.
fn privacy_hint(home: Option<&Path>, project: &Path) -> Option<&'static str> {
    const PROTECTED: [&str; 5] = [
        "Documents",
        "Desktop",
        "Downloads",
        "Library/Mobile Documents",
        "Library/CloudStorage",
    ];
    // Compared without case, as APFS compares names by default.
    let lower = |path: &Path| PathBuf::from(path.to_string_lossy().to_lowercase());
    let project = lower(project);
    let protected = project.starts_with("/volumes")
        || home.is_some_and(|home| {
            PROTECTED
                .iter()
                .any(|folder| project.starts_with(lower(&home.join(folder))))
        });
    protected.then_some(PRIVACY_HINT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_link_to_a_protected_folder_gets_the_hint_without_reading_inside_it() {
        let dir = tempfile::tempdir().unwrap();
        // Resolved, as a home folder has no links on the way (/var is one, to /private/var).
        let home = &dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(home.join("Documents/code/repo")).unwrap();
        std::fs::create_dir(home.join("Developer")).unwrap();
        std::os::unix::fs::symlink("Documents/code", home.join("code")).unwrap();
        std::os::unix::fs::symlink("../code/repo", home.join("Developer/repo")).unwrap();
        let hint = |project: PathBuf| async move { hint_through_links(Some(home), &project).await };
        assert!(hint(home.join("Documents/x")).await.is_some(), "no link");
        assert!(
            hint(home.join("code/repo")).await.is_some(),
            "a folder on the way"
        );
        assert!(
            hint(home.join("Developer/repo")).await.is_some(),
            "relative, twice"
        );
        assert_eq!(hint(home.join("Developer")).await, None);
        assert_eq!(hint(home.join("gone/repo")).await, None);
        // A link to itself ends at the limit.
        std::os::unix::fs::symlink("loop", home.join("loop")).unwrap();
        assert_eq!(hint(home.join("loop/repo")).await, None);
    }

    #[tokio::test]
    async fn a_folder_git_cannot_enter_is_an_error_not_a_folder_outside_git() {
        let dir = tempfile::tempdir().unwrap();
        // A file stands in for the folder: git cannot change into it, as into one macOS
        // refused, and the start must stop rather than run in the project folder.
        let file = dir.path().join("file");
        std::fs::write(&file, "").unwrap();
        let err = is_repo_top(&file).await.expect_err("an error");
        assert!(
            format!("{err:#}").contains("git rev-parse failed in"),
            "{err:#}"
        );
    }

    #[test]
    fn a_timeout_in_a_protected_folder_names_the_privacy_setting() {
        let home = Path::new("/Users/u");
        let hint = |project: &str| privacy_hint(Some(home), Path::new(project));
        assert!(
            hint("/Users/u/Documents/vps")
                .unwrap()
                .contains("Privacy & Security > Files and Folders")
        );
        assert!(hint("/Users/u/Library/Mobile Documents/x").is_some());
        assert!(hint("/Users/u/Library/CloudStorage/Dropbox/x").is_some());
        assert!(hint("/Volumes/External/repo").is_some());
        assert!(hint("/users/u/documents/vps").is_some(), "without case");
        assert_eq!(hint("/Users/u/Developer/repo"), None);
        assert_eq!(hint("/Users/u/DocumentsOld/repo"), None);
        assert_eq!(privacy_hint(None, Path::new("/Users/u/Documents/x")), None);
    }

    #[test]
    fn only_a_failure_macos_denied_counts_as_denied() {
        let refused = "fatal: cannot change to '/Users/u/Documents/x': Operation not permitted\n";
        let eintr = "fatal: Unable to read current working directory: Interrupted system call\n";
        assert!(denied(LOCAL, false, refused));
        assert!(denied(LOCAL, false, eintr));
        assert!(!denied(LOCAL, false, "fatal: not a git repository\n"));
        assert!(!denied(LOCAL, true, refused), "not on success");
        assert!(!denied(LOCAL, true, eintr), "not on success");
        assert!(!denied(FETCH, false, refused), "not for a fetch");
        assert!(!denied(FETCH, false, eintr), "not for a fetch");
        assert!(!denied(WORKTREE_OP, false, eintr), "not for worktree op");
    }

    #[tokio::test]
    async fn eintr_in_protected_macos_folders_is_classified_as_privacy_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(home.join("Documents/vps")).unwrap();
        std::fs::create_dir_all(home.join("Desktop/app")).unwrap();
        std::fs::create_dir_all(home.join("Downloads/repo")).unwrap();
        std::fs::create_dir_all(home.join("Developer/safe")).unwrap();
        std::os::unix::fs::symlink("../Documents/vps", home.join("Developer/vps-link")).unwrap();

        let eintr = "fatal: Unable to read current working directory: Interrupted system call\n";
        let args = &["rev-parse", "--is-inside-work-tree", "--show-prefix"];

        for rel in [
            "Documents/vps",
            "Desktop/app",
            "Downloads/repo",
            "Developer/vps-link",
        ] {
            let project = home.join(rel);
            let refusal =
                classify_denied_with_home(Some(&home), &project, args, LOCAL, false, eintr)
                    .await
                    .unwrap_or_else(|| panic!("expected PrivacyRefusal for {rel}"));
            assert_eq!(refusal.project, project);
            assert!(
                refusal.detail.contains("Interrupted system call"),
                "{}",
                refusal.detail
            );
            assert!(
                refusal
                    .detail
                    .contains("Privacy & Security > Files and Folders"),
                "{}",
                refusal.detail
            );

            // Typed error survives anyhow `.context(...)` wrapping.
            let wrapped: anyhow::Error = anyhow::Error::new(refusal).context("preparing worker");
            let found = privacy_refusal(&wrapped).expect("downcast PrivacyRefusal through context");
            assert_eq!(found.project, project);
        }

        // Unprotected folder, missing home, fetch, or unrelated stderr must NOT classify as TCC refusal.
        assert_eq!(
            classify_denied_with_home(
                Some(&home),
                &home.join("Developer/safe"),
                args,
                LOCAL,
                false,
                eintr,
            )
            .await,
            None
        );
        assert_eq!(
            classify_denied_with_home(None, &home.join("Documents/vps"), args, LOCAL, false, eintr)
                .await,
            None
        );
        assert_eq!(
            classify_denied_with_home(
                Some(&home),
                &home.join("Documents/vps"),
                &["fetch", "--quiet", "origin"],
                FETCH,
                false,
                eintr,
            )
            .await,
            None
        );
        assert_eq!(
            classify_denied_with_home(
                Some(&home),
                &home.join("Documents/vps"),
                args,
                LOCAL,
                false,
                "fatal: not a git repository\n",
            )
            .await,
            None
        );
    }

    #[test]
    fn only_a_folder_git_could_not_change_to_counts_as_missing() {
        assert!(folder_missing(
            "fatal: cannot change to '/Users/u/gone': No such file or directory\n"
        ));
        assert!(!folder_missing(
            "fatal: unable to access '.git/config': No such file or directory\n"
        ));
        assert!(!folder_missing(
            "fatal: cannot change to '/Users/u/file': Not a directory\n"
        ));
    }

    #[tokio::test]
    async fn a_git_folder_that_cannot_be_read_is_an_error_not_a_folder_outside_git() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        std::fs::create_dir(&project).unwrap();
        // No repository, so git answers "not a git repository" and `.git` is read: absent.
        assert!(!is_repo_top(&project).await.unwrap());
        // The read of `.git` as macOS refuses it; without search permission on the folder
        // git itself cannot enter, so the result of the read is tested apart from git.
        std::fs::set_permissions(&project, std::fs::Permissions::from_mode(0o600)).unwrap();
        let read = std::fs::metadata(project.join(".git"));
        std::fs::set_permissions(&project, std::fs::Permissions::from_mode(0o700)).unwrap();
        // root reads it anyway.
        if read
            .as_ref()
            .is_err_and(|err| err.kind() == std::io::ErrorKind::PermissionDenied)
        {
            assert!(
                git_dir_refused(Ok(read))
                    .unwrap()
                    .contains("Permission denied")
            );
        }
        let absent = std::fs::metadata(project.join(".git"));
        assert_eq!(git_dir_refused(Ok(absent)), None);
        let interrupted: std::io::Result<std::fs::Metadata> = Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "Interrupted system call",
        ));
        assert!(
            git_dir_refused(Ok(interrupted))
                .unwrap()
                .contains("Interrupted system call")
        );
        let slow = tokio::time::timeout(Duration::ZERO, std::future::pending()).await;
        assert_eq!(git_dir_refused(slow).unwrap(), "no answer in 1s");
    }

    #[tokio::test]
    async fn a_git_command_that_hangs_is_stopped_at_its_timeout() {
        let dir = tempfile::tempdir().unwrap();
        // Reading a FIFO with no writer blocks, as git does on an unanswered macOS prompt.
        let fifo = dir.path().join("fifo");
        let made = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(made.success());
        let wait = Wait {
            limit: Duration::from_millis(300),
            ..LOCAL
        };
        let err = git(dir.path(), &["hash-object", "fifo"], wait)
            .await
            .err()
            .expect("stopped");
        assert!(
            format!("{err:#}").contains("git hash-object fifo timed out in"),
            "{err:#}"
        );
    }

    /// Runs git in `dir` with no user or system config, so signing or hooks set there do not
    /// apply, and panics when it fails.
    fn run(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
        String::from_utf8(out.stdout).unwrap()
    }

    /// A clone of a repository with one commit on `branch`, with `origin/HEAD` set.
    fn clone(dir: &Path, branch: &str) -> PathBuf {
        let origin = dir.join("origin");
        std::fs::create_dir(&origin).unwrap();
        run(
            &origin,
            &["init", "--quiet", &format!("--initial-branch={branch}")],
        );
        run(
            &origin,
            &["commit", "--quiet", "--allow-empty", "-m", "first"],
        );
        run(dir, &["clone", "--quiet", "origin", "repo"]);
        dir.join("repo")
    }

    fn first_task() -> TaskId {
        "factory-1".parse().unwrap()
    }

    fn at() -> Timestamp {
        "2026-11-08T13:20:05Z".parse().unwrap()
    }

    async fn start(project: &Path) -> Option<NewWorktree> {
        worker_worktree(project, &first_task(), at()).await.unwrap()
    }

    #[tokio::test]
    async fn folders_outside_git_or_missing_start_in_place() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(start(dir.path()).await, None);
        assert_eq!(start(&dir.path().join("gone")).await, None);
    }

    #[tokio::test]
    async fn a_folder_nested_in_a_repository_starts_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let nested = repo.join("notes");
        std::fs::create_dir(&nested).unwrap();
        assert_eq!(start(&nested).await, None);
        assert!(start(&repo).await.is_some());
    }

    #[tokio::test]
    async fn a_first_start_creates_the_branch_from_the_remotes_default_branch() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "trunk");
        assert_eq!(
            start(&repo).await,
            Some(NewWorktree {
                base: "origin/trunk".into(),
                branch: "task/factory-1".into()
            })
        );
    }

    #[tokio::test]
    async fn a_worker_branch_is_named_after_its_task_and_never_reused() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let task: TaskId = "factory-7".parse().unwrap();
        let first = worker_worktree(&repo, &task, at()).await.unwrap();
        assert_eq!(
            first,
            Some(NewWorktree {
                base: "origin/main".into(),
                branch: "task/factory-7".into()
            })
        );
        run(&repo, &["branch", "task/factory-7", "origin/main"]);
        let again = worker_worktree(&repo, &task, at()).await.unwrap().unwrap();
        assert_eq!(again.branch, "task/factory-7-20261108-132005");
    }

    #[tokio::test]
    async fn a_review_starts_on_the_pull_requests_branch_once_fetched() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let task: TaskId = "factory-7".parse().unwrap();
        // The branches exist on the remote only: the clone has not fetched them.
        run(
            &dir.path().join("origin"),
            &["branch", "task/factory-7", "main"],
        );
        run(
            &dir.path().join("origin"),
            &["branch", "task/factory-7-20261108-132005", "main"],
        );
        let on_pr = review_worktree(
            &repo,
            &task,
            ReviewTarget::PullRequest("task/factory-7"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            on_pr.worktree,
            NewWorktree {
                base: "origin/task/factory-7".into(),
                branch: "review/factory-7".into()
            }
        );
        assert_eq!(on_pr.source, ReviewBase::PullRequest);
        assert_eq!(on_pr.fetch_error, None);
        run(&repo, &["rev-parse", "--verify", "origin/task/factory-7"]);

        // Task branch fallback (including time-suffixed worker branches).
        let on_task = review_worktree(
            &repo,
            &task,
            ReviewTarget::TaskBranch("task/factory-7-20261108-132005"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            on_task.worktree.base,
            "origin/task/factory-7-20261108-132005"
        );
        assert_eq!(on_task.source, ReviewBase::TaskBranch);
        assert_eq!(on_task.fetch_error, None);

        // A merged PR whose base is the default branch still counts as resolved PullRequest.
        let on_merged_default =
            review_worktree(&repo, &task, ReviewTarget::PullRequest("main"), at())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(on_merged_default.worktree.base, "origin/main");
        assert_eq!(on_merged_default.source, ReviewBase::PullRequest);
        assert_eq!(on_merged_default.fetch_error, None);

        // No target, a branch the remote lacks, or an invalid/option name: default base.
        for (target, expects_err) in [
            (ReviewTarget::None, false),
            (ReviewTarget::PullRequest("task/gone"), true),
            (ReviewTarget::TaskBranch("task/gone"), true),
            (ReviewTarget::PullRequest("--upload-pack=x"), true),
            (ReviewTarget::PullRequest("a:b"), true),
        ] {
            let prepared = review_worktree(&repo, &task, target, at())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(prepared.worktree.base, "origin/main", "{target:?}");
            assert_eq!(prepared.source, ReviewBase::DefaultBase, "{target:?}");
            assert_eq!(prepared.fetch_error.is_some(), expects_err, "{target:?}");
        }
    }

    #[tokio::test]
    async fn without_origin_head_the_base_is_the_first_branch_that_exists() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "master");
        run(&repo, &["remote", "set-head", "origin", "--delete"]);
        assert_eq!(start(&repo).await.unwrap().base, "origin/master");
        run(&repo, &["remote", "remove", "origin"]);
        assert_eq!(start(&repo).await.unwrap().base, "master");
        run(&repo, &["branch", "-m", "master", "develop"]);
        let err = worker_worktree(&repo, &first_task(), at())
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("git remote set-head origin --auto")
        );
    }

    #[tokio::test]
    async fn a_restart_leaves_the_old_worktree_and_branch_and_takes_a_new_branch() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let old = dir.path().join("old");
        let old_s = old.to_str().unwrap();
        run(
            &repo,
            &[
                "worktree",
                "add",
                "--quiet",
                "-b",
                "task/factory-1",
                old_s,
                "origin/main",
            ],
        );
        std::fs::write(old.join(".env"), "ignored, maybe").unwrap();
        assert_eq!(
            start(&repo).await.unwrap().branch,
            "task/factory-1-20261108-132005"
        );
        assert!(old.join(".env").exists(), "the old worktree is untouched");
        assert_eq!(
            run(&repo, &["branch", "--format=%(refname:short)"]),
            "main\ntask/factory-1\n"
        );
    }

    #[tokio::test]
    async fn worktree_manager_creates_tracks_collides_and_safely_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let task: TaskId = "factory-42".parse().unwrap();

        // Non-git folder starts in-place (Ok(None)).
        let plain = dir.path().join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        assert_eq!(
            manager
                .prepare_worker(&plain, None, &task, "run-plain", at())
                .await
                .unwrap(),
            None
        );

        // Git repo gets an isolated worktree under `$BOARD_HOME/worktrees/<repo-slug>/<id>`.
        let h1 = manager
            .prepare_worker(
                &repo,
                Some("github.com/org/agent-board"),
                &task,
                "run-1",
                at(),
            )
            .await
            .unwrap()
            .expect("managed worktree created");
        assert_eq!(h1.repo_slug, "github.com-org-agent-board");
        assert_eq!(h1.branch, "task/factory-42");
        assert_eq!(h1.base, "origin/main");
        assert_eq!(
            h1.path,
            home.root()
                .join("worktrees")
                .join("github.com-org-agent-board")
                .join("run-1")
        );
        assert!(h1.path.exists());
        assert_eq!(
            run(&h1.path, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(),
            "task/factory-42"
        );

        // Persisted in JsonWorktreeStore and readable by a fresh manager instance.
        let reloaded = WorktreeManager::for_home(home.clone());
        let records = reloaded.records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, "github.com-org-agent-board/run-1");
        assert_eq!(records[0].status, WorktreeStatus::Active);

        // Second start for the same task gets the `-YYYYMMDD-HHMMSS` branch suffix and never
        // touches the first worktree.
        let h2 = manager
            .prepare_worker(
                &repo,
                Some("github.com/org/agent-board"),
                &task,
                "run-2",
                at(),
            )
            .await
            .unwrap()
            .expect("second managed worktree");
        assert_eq!(h2.branch, "task/factory-42-20261108-132005");
        assert_ne!(h1.path, h2.path);
        assert!(h2.path.exists());

        // Make `h1` dirty with an untracked file; cleanup MUST refuse and write a Trail Rule record.
        std::fs::write(h1.path.join("wip.txt"), "unsaved work").unwrap();
        let dirty_outcome = manager.cleanup(&h1.id, at()).await.unwrap().unwrap();
        match dirty_outcome {
            CleanupOutcome::SkippedDirty {
                id,
                path,
                dirty_entries,
                trail_path,
                ..
            } => {
                assert_eq!(id, "github.com-org-agent-board/run-1");
                assert_eq!(path, h1.path);
                assert!(dirty_entries.iter().any(|l| l.contains("wip.txt")));
                assert!(trail_path.exists());
                let trail = std::fs::read_to_string(&trail_path).unwrap();
                assert!(trail.contains("cleanup_skipped_dirty"), "{trail}");
                assert!(trail.contains("wip.txt"), "{trail}");
            }
            other => panic!("expected SkippedDirty, got {other:?}"),
        }
        assert!(
            h1.path.join("wip.txt").exists(),
            "dirty worktree must remain untouched on disk"
        );
        assert_eq!(
            manager.store().get(&h1.id).unwrap().unwrap().status,
            WorktreeStatus::DirtySkipped
        );

        // `h2` is clean: cleanup removes the directory and store record while keeping the branch ref.
        let clean_outcome = manager.cleanup(&h2.id, at()).await.unwrap().unwrap();
        assert_eq!(
            clean_outcome,
            CleanupOutcome::Removed {
                id: h2.id.clone(),
                path: h2.path.clone(),
                branch: h2.branch.clone(),
            }
        );
        assert!(!h2.path.exists());
        assert_eq!(manager.store().get(&h2.id).unwrap(), None);
        assert!(
            run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == h2.branch),
            "git branch ref must remain intact after clean worktree removal"
        );

        // `cleanup_ended` skips active ids and already-DirtySkipped worktrees without re-spamming.
        let h3 = manager
            .prepare_worker(
                &repo,
                Some("github.com/org/agent-board"),
                &"factory-43".parse().unwrap(),
                "run-3",
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        let active = BTreeSet::from([h3.id.clone()]);
        let ended = manager.cleanup_ended(&active, at()).await.unwrap();
        assert!(
            ended.is_empty(),
            "h1 is DirtySkipped and h3 is active: {ended:?}"
        );
        let ended = manager.cleanup_ended(&BTreeSet::new(), at()).await.unwrap();
        assert_eq!(ended.len(), 1);
        assert!(matches!(ended[0], CleanupOutcome::Removed { .. }));
        assert!(!h3.path.exists());
    }

    #[tokio::test]
    async fn worktree_manager_prepare_review_fetches_pr_head_and_checks_it_out() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");
        run(&origin, &["checkout", "-b", "feat/review-me"]);
        std::fs::write(origin.join("feature.txt"), "hello\n").unwrap();
        run(&origin, &["add", "feature.txt"]);
        run(&origin, &["commit", "--quiet", "-m", "add feature"]);
        run(&origin, &["checkout", "main"]);

        let manager = WorktreeManager::for_home(home);
        let task: TaskId = "factory-9".parse().unwrap();
        let prepared = manager
            .prepare_review(
                &repo,
                Some("github.com/org/demo"),
                &task,
                "review-run-1",
                ReviewTarget::PullRequest("feat/review-me"),
                at(),
            )
            .await
            .unwrap()
            .expect("review worktree created");
        assert_eq!(prepared.source, ReviewBase::PullRequest);
        assert_eq!(prepared.fetch_error, None);
        assert_eq!(prepared.handle.base, "origin/feat/review-me");
        assert_eq!(prepared.handle.branch, "review/factory-9");
        assert_eq!(
            std::fs::read_to_string(prepared.handle.path.join("feature.txt")).unwrap(),
            "hello\n"
        );
        let removed = manager
            .cleanup(&prepared.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(removed, CleanupOutcome::Removed { .. }));
        assert!(
            !run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == "review/factory-9"),
            "ephemeral review branch should be deleted after clean cleanup"
        );
    }

    #[tokio::test]
    async fn worktree_manager_scopes_store_keys_per_repo_and_retries_cleanup_errors() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let dir_a = dir.path().join("a");
        let dir_b = dir.path().join("b");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();
        let repo_a = clone(&dir_a, "main");
        let repo_b = clone(&dir_b, "main");

        let manager = WorktreeManager::for_home(home);
        let task: TaskId = "factory-1".parse().unwrap();

        // Same run_id across two different repos must NOT overwrite each other in WorktreeStore.
        let ha = manager
            .prepare_worker(&repo_a, Some("github.com/org/alpha"), &task, "run-1", at())
            .await
            .unwrap()
            .unwrap();
        let hb = manager
            .prepare_worker(&repo_b, Some("github.com/org/beta"), &task, "run-1", at())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(ha.id, hb.id);
        assert_eq!(manager.records().unwrap().len(), 2);

        // Mark `ha` as CleanupError (simulating a prior transient failure): cleanup_ended MUST retry it.
        let mut rec_a = manager.store().get(&ha.id).unwrap().unwrap();
        rec_a.status = WorktreeStatus::CleanupError;
        manager.store().upsert(rec_a).unwrap();

        let active = BTreeSet::from([hb.id.clone()]);
        let outcomes = manager.cleanup_ended(&active, at()).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0], CleanupOutcome::Removed { ref id, .. } if id == &ha.id));
        assert!(!ha.path.exists());
        assert!(hb.path.exists());
        assert_eq!(manager.records().unwrap().len(), 1);

        // Clean up `hb` too.
        let outcomes = manager.cleanup_ended(&BTreeSet::new(), at()).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(!hb.path.exists());
    }

    #[tokio::test]
    async fn worker_worktree_with_base_uses_configured_branch_over_origin_head() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");
        run(&origin, &["checkout", "-b", "fork"]);
        std::fs::write(origin.join("fork-only.txt"), "fork\n").unwrap();
        run(&origin, &["add", "fork-only.txt"]);
        run(&origin, &["commit", "--quiet", "-m", "fork commit"]);
        run(&origin, &["checkout", "main"]);

        let task: TaskId = "app-321".parse().unwrap();
        // Default (`None`) still follows `origin/HEAD` (`origin/main`).
        let default_wt = worker_worktree_with_base(&repo, &task, None, at())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(default_wt.base, "origin/main");

        // Explicit `Some("fork")` fetches and branches from `origin/fork` despite `origin/HEAD -> origin/main`.
        let fork_wt = worker_worktree_with_base(&repo, &task, Some("fork"), at())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fork_wt.base, "origin/fork");
        assert_eq!(fork_wt.branch, "task/app-321");

        // Leading `origin/` is normalized too.
        let prefixed_wt = worker_worktree_with_base(&repo, &task, Some("origin/fork"), at())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prefixed_wt.base, "origin/fork");

        // Missing configured base branch fails with an actionable error instead of silently falling back to main.
        let err = worker_worktree_with_base(&repo, &task, Some("nonexistent"), at())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("nonexistent"),
            "expected missing branch in error: {err:#}"
        );

        // `review_worktree_with_base` falls back to configured base when `ReviewTarget::None`
        // and skips a redundant fetch when `ReviewTarget::PullRequest` matches that base.
        let rev_none =
            review_worktree_with_base(&repo, &task, ReviewTarget::None, Some("fork"), at())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(rev_none.source, ReviewBase::DefaultBase);
        assert_eq!(rev_none.worktree.base, "origin/fork");
        assert!(rev_none.fetch_error.is_none());

        let rev_same = review_worktree_with_base(
            &repo,
            &task,
            ReviewTarget::PullRequest("fork"),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(rev_same.source, ReviewBase::PullRequest);
        assert_eq!(rev_same.worktree.base, "origin/fork");
        assert!(rev_same.fetch_error.is_none());

        let rev_err =
            review_worktree_with_base(&repo, &task, ReviewTarget::None, Some("nonexistent"), at())
                .await
                .unwrap_err();
        assert!(
            rev_err.to_string().contains("nonexistent"),
            "expected missing branch error from review_worktree_with_base: {rev_err:#}"
        );
    }

    #[tokio::test]
    async fn worktree_manager_cleanup_deletes_ephemeral_review_branch() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let task: TaskId = "agent-board-832".parse().unwrap();

        let prepared = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &task,
                "review-run-1",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .expect("review worktree created");
        assert_eq!(prepared.handle.branch, "review/agent-board-832");
        assert!(
            run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == "review/agent-board-832")
        );

        let outcome = manager
            .cleanup(&prepared.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, CleanupOutcome::Removed { .. }));
        assert!(
            !run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == "review/agent-board-832"),
            "ephemeral review/* branch must be deleted on clean worktree removal"
        );
        let events =
            std::fs::read_to_string(home.root().join("state/worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"removed\"") && events.contains("\"branch_deleted\":true"),
            "{events}"
        );

        // `cleanup_ended` deletes ephemeral review/* branches too.
        let ended_prep = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &"agent-board-833".parse().unwrap(),
                "review-run-2",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        let outcomes = manager.cleanup_ended(&BTreeSet::new(), at()).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0], CleanupOutcome::Removed { .. }));
        assert!(
            !run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == ended_prep.handle.branch),
            "cleanup_ended must delete ephemeral review/* branch"
        );

        // AlreadyGone worktree directory still deletes the leftover ephemeral review/* branch.
        let gone_prep = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &"agent-board-834".parse().unwrap(),
                "review-run-3",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(&gone_prep.handle.path).unwrap();
        let gone_outcome = manager
            .cleanup(&gone_prep.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(gone_outcome, CleanupOutcome::AlreadyGone { .. }));
        assert!(
            !run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == gone_prep.handle.branch),
            "AlreadyGone cleanup must prune ephemeral review/* branch too"
        );

        // Local-only repo (no `origin` remote) still deletes a clean ephemeral review/* branch.
        let local_repo = dir.path().join("local-only");
        std::fs::create_dir(&local_repo).unwrap();
        run(&local_repo, &["init", "--quiet", "--initial-branch=main"]);
        run(
            &local_repo,
            &["commit", "--quiet", "--allow-empty", "-m", "init"],
        );
        let local_prep = manager
            .prepare_review(
                &local_repo,
                Some("local/only"),
                &"agent-board-835".parse().unwrap(),
                "review-local-1",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(local_prep.handle.base, "main");
        let local_removed = manager
            .cleanup(&local_prep.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(local_removed, CleanupOutcome::Removed { .. }));
        assert!(
            !run(&local_repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == local_prep.handle.branch),
            "local-only repo should delete clean ephemeral review/* branch"
        );

        // Non-review worker `task/*` branch is still preserved on cleanup.
        let worker = manager
            .prepare_worker(
                &repo,
                Some("github.com/org/agent-board"),
                &"agent-board-836".parse().unwrap(),
                "worker-run-1",
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        let worker_removed = manager.cleanup(&worker.id, at()).await.unwrap().unwrap();
        assert!(matches!(worker_removed, CleanupOutcome::Removed { .. }));
        assert!(
            run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == worker.branch),
            "non-review worker branch must remain intact after cleanup"
        );
    }

    #[tokio::test]
    async fn worktree_manager_cleanup_preserves_dirty_unpushed_and_records_branch_failure() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");
        let manager = WorktreeManager::for_home(home.clone());

        // 1. Dirty review worktree: neither worktree nor branch is removed.
        let dirty_prep = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &"factory-10".parse().unwrap(),
                "review-dirty",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        std::fs::write(dirty_prep.handle.path.join("notes.tmp"), "untracked").unwrap();
        let dirty_outcome = manager
            .cleanup(&dirty_prep.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(dirty_outcome, CleanupOutcome::SkippedDirty { .. }));
        assert!(dirty_prep.handle.path.exists());
        assert!(
            run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == dirty_prep.handle.branch),
            "dirty review worktree must keep its local branch"
        );

        // 2. Clean review worktree with a unique unpushed local commit: worktree is removed,
        //    branch is preserved, and a Trail Rule record is written.
        let unpushed_prep = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &"factory-11".parse().unwrap(),
                "review-unpushed",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        std::fs::write(unpushed_prep.handle.path.join("local.txt"), "precious\n").unwrap();
        run(&unpushed_prep.handle.path, &["add", "local.txt"]);
        run(
            &unpushed_prep.handle.path,
            &["commit", "--quiet", "-m", "unpushed review edit"],
        );
        let head_sha = run(&unpushed_prep.handle.path, &["rev-parse", "HEAD"])
            .trim()
            .to_owned();
        let unpushed_outcome = manager
            .cleanup(&unpushed_prep.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(unpushed_outcome, CleanupOutcome::Removed { .. }));
        assert!(!unpushed_prep.handle.path.exists());
        assert!(
            run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == unpushed_prep.handle.branch),
            "review branch with unique unpushed commits must be preserved"
        );
        let events =
            std::fs::read_to_string(home.root().join("state/worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"branch_cleanup_skipped_unpushed\"")
                && events.contains(&head_sha)
                && events.contains("\"unique_commits\":1"),
            "expected Trail Rule record for preserved unpushed review branch: {events}"
        );

        // 3. Merged PR branch pruned locally after merge into origin/main: base ref is gone,
        //    but commit is on origin/main, so cleanup still deletes the ephemeral review branch.
        run(&origin, &["checkout", "-b", "feat/merged-pr"]);
        std::fs::write(origin.join("merged.txt"), "ok\n").unwrap();
        run(&origin, &["add", "merged.txt"]);
        run(&origin, &["commit", "--quiet", "-m", "pr commit"]);
        run(&origin, &["checkout", "main"]);
        let merged_prep = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &"factory-12".parse().unwrap(),
                "review-merged",
                ReviewTarget::PullRequest("feat/merged-pr"),
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        run(
            &origin,
            &["merge", "--quiet", "--ff-only", "feat/merged-pr"],
        );
        run(&origin, &["branch", "-d", "feat/merged-pr"]);
        run(&repo, &["fetch", "--quiet", "--prune", "origin"]);
        let merged_outcome = manager
            .cleanup(&merged_prep.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(merged_outcome, CleanupOutcome::Removed { .. }));
        assert!(
            !run(&repo, &["branch", "--format=%(refname:short)"])
                .lines()
                .any(|b| b == merged_prep.handle.branch),
            "ephemeral review branch whose base was merged & pruned should still be deleted"
        );

        // 4. Branch deletion failure (e.g. branch checked out in repo_root): recorded via
        //    Trail Rule (`branch_cleanup_failed`) without losing info.
        let fail_prep = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &"factory-13".parse().unwrap(),
                "review-branch-fail",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(&fail_prep.handle.path).unwrap();
        run(&repo, &["worktree", "prune"]);
        run(&repo, &["checkout", "--quiet", &fail_prep.handle.branch]);
        let fail_outcome = manager
            .cleanup(&fail_prep.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(fail_outcome, CleanupOutcome::AlreadyGone { .. }));
        let events =
            std::fs::read_to_string(home.root().join("state/worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"branch_cleanup_failed\"")
                && events.contains(&fail_prep.handle.branch),
            "expected Trail Rule record for branch deletion failure: {events}"
        );

        // 5. Fatal git error while probing the branch ref (e.g. non-git repo_root) must record
        //    `branch_cleanup_failed` instead of silently treating it as AlreadyAbsent.
        let non_git = dir.path().join("not-a-repo");
        std::fs::create_dir(&non_git).unwrap();
        let bad_record = WorktreeRecord {
            id: "bad-repo/review-bad".into(),
            repo_slug: "bad-repo".into(),
            repo_root: non_git,
            path: dir.path().join("missing-worktree"),
            branch: "review/factory-14".into(),
            base: "origin/main".into(),
            status: WorktreeStatus::Active,
            created_at: at(),
            last_used_at: at(),
            cleanup_note: None,
            cleanup_attempts: 0,
            next_cleanup_retry_at: None,
            last_cleanup_error: None,
        };
        manager.store().upsert(bad_record.clone()).unwrap();
        let bad_outcome = manager
            .cleanup(&bad_record.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(bad_outcome, CleanupOutcome::AlreadyGone { .. }));
        let events =
            std::fs::read_to_string(home.root().join("state/worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"branch_cleanup_failed\"")
                && events.contains("\"branch\":\"review/factory-14\"")
                && events.contains("not a git repository"),
            "expected Trail Rule record for fatal rev-parse failure: {events}"
        );
    }

    #[test]
    fn strip_timestamp_suffix_handles_nested_and_edge_cases() {
        assert_eq!(
            strip_timestamp_suffix("review/agent-board-818"),
            "review/agent-board-818"
        );
        assert_eq!(
            strip_timestamp_suffix("review/agent-board-818-20261127-120129"),
            "review/agent-board-818"
        );
        assert_eq!(
            strip_timestamp_suffix("review/agent-board-818-20261127-120129-8"),
            "review/agent-board-818"
        );
        assert_eq!(
            strip_timestamp_suffix("review/agent-board-818-20261127-120129-20261127-120129-8"),
            "review/agent-board-818"
        );
        assert_eq!(
            strip_timestamp_suffix("review/agent-board-818-20261127-120129-2-20261127-120130-3"),
            "review/agent-board-818"
        );
        assert_eq!(
            strip_timestamp_suffix("task/factory-7-20261108-132005"),
            "task/factory-7"
        );
        assert_eq!(
            strip_timestamp_suffix("review/-20261127-120129"),
            "review/-20261127-120129"
        );
        assert_eq!(
            strip_timestamp_suffix("review/20261127-120129"),
            "review/20261127-120129"
        );
        assert_eq!(
            strip_timestamp_suffix("review/proj-99999999-999999"),
            "review/proj-99999999-999999"
        );
    }

    #[test]
    fn task_branch_id_extracts_owner_task_and_ignores_non_task_branches() {
        let id = |s: &str| Some(s.parse::<TaskId>().unwrap());
        assert_eq!(task_branch_id("task/acme-105"), id("acme-105"));
        assert_eq!(
            task_branch_id("task/acme-105-20261124-120000"),
            id("acme-105")
        );
        assert_eq!(
            task_branch_id("task/acme-105-20261124-120000-2"),
            id("acme-105")
        );
        assert_eq!(
            task_branch_id("task/agent-board-717"),
            id("agent-board-717")
        );
        assert_eq!(
            task_branch_id("task/agent-board-717-rework"),
            id("agent-board-717")
        );
        assert_eq!(task_branch_id("task/acme-105/part2"), id("acme-105"));
        assert_eq!(task_branch_id("task/deploy"), None);
        assert_eq!(task_branch_id("task/fix-bug"), None);
        assert_eq!(task_branch_id("feat/acme-105"), None);
        assert_eq!(task_branch_id("review/acme-105"), None);
        assert_eq!(task_branch_id("main"), None);
    }

    #[tokio::test]
    async fn branch_collision_suffixing_never_nests_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home);
        let task: TaskId = "agent-board-818".parse().unwrap();
        let t1: Timestamp = "2026-11-27T12:01:29Z".parse().unwrap();
        let t2: Timestamp = "2026-11-27T12:01:30Z".parse().unwrap();

        run(&repo, &["branch", "review/agent-board-818", "origin/main"]);
        run(
            &repo,
            &[
                "branch",
                "review/agent-board-818-20261127-120129",
                "origin/main",
            ],
        );

        let prepared = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &task,
                "review-retry-1",
                ReviewTarget::None,
                t1,
            )
            .await
            .unwrap()
            .expect("retry review worktree");
        assert_eq!(
            prepared.handle.branch,
            "review/agent-board-818-20261127-120129-2"
        );

        // Passing an already-suffixed branch at a later timestamp replaces the suffix cleanly.
        let next_same_sec = unique_branch(
            &repo,
            "review/agent-board-818-20261127-120129-2".to_owned(),
            t1,
        )
        .await
        .unwrap();
        assert_eq!(next_same_sec, "review/agent-board-818-20261127-120129-3");

        let next_later_sec = unique_branch(
            &repo,
            "review/agent-board-818-20261127-120129-2".to_owned(),
            t2,
        )
        .await
        .unwrap();
        assert_eq!(next_later_sec, "review/agent-board-818-20261127-120130");

        // Legacy already-nested branch name normalizes back to a single timestamp.
        run(
            &repo,
            &[
                "branch",
                "review/agent-board-818-20261127-120129-20261127-120129-8",
                "origin/main",
            ],
        );
        let normalized = unique_branch(
            &repo,
            "review/agent-board-818-20261127-120129-20261127-120129-8".to_owned(),
            t2,
        )
        .await
        .unwrap();
        assert_eq!(normalized, "review/agent-board-818-20261127-120130");
    }

    #[test]
    fn permanent_cleanup_error_classification_detects_broken_gitfiles_and_ignores_transient() {
        let dir = tempfile::tempdir().unwrap();

        // Missing gitdir target (absolute path).
        let broken_abs = dir.path().join("broken-abs");
        std::fs::create_dir(&broken_abs).unwrap();
        std::fs::write(
            broken_abs.join(".git"),
            format!(
                "gitdir: {}\n",
                dir.path().join("nonexistent-gitdir").display()
            ),
        )
        .unwrap();
        assert!(has_broken_gitfile(&broken_abs));
        assert!(is_permanent_cleanup_error("generic failure", &broken_abs));

        // Missing gitdir target (relative path).
        let broken_rel = dir.path().join("broken-rel");
        std::fs::create_dir(&broken_rel).unwrap();
        std::fs::write(broken_rel.join(".git"), "gitdir: ../does-not-exist\n").unwrap();
        assert!(has_broken_gitfile(&broken_rel));

        // Malformed .git gitfile (no `gitdir:` prefix).
        let malformed = dir.path().join("malformed");
        std::fs::create_dir(&malformed).unwrap();
        std::fs::write(malformed.join(".git"), "garbage\n").unwrap();
        assert!(has_broken_gitfile(&malformed));

        // Valid gitfile pointing to an existing directory.
        let target = dir.path().join("existing-gitdir");
        std::fs::create_dir(&target).unwrap();
        let healthy = dir.path().join("healthy");
        std::fs::create_dir(&healthy).unwrap();
        std::fs::write(
            healthy.join(".git"),
            format!("gitdir: {}\n", target.display()),
        )
        .unwrap();
        assert!(!has_broken_gitfile(&healthy));

        // Permanent git stderr patterns are classified regardless of filesystem state.
        for msg in [
            "git status failed: fatal: gitfile does not point to a valid repository: /tmp/x",
            "git status failed: fatal: invalid gitfile format: /tmp/x/.git",
            "git status failed: fatal: not a git repository: (null)",
            "git status failed: fatal: not a git repository (or any of the parent directories): .git",
            "git worktree remove failed: fatal: '/tmp/wt' is not a working tree",
            "git worktree remove failed: fatal: '/tmp/wt' is not a valid git worktree",
        ] {
            assert!(
                is_permanent_cleanup_error(msg, &healthy),
                "expected permanent classification for: {msg}"
            );
        }

        // Transient errors must NOT be classified as permanent.
        for msg in [
            "git status failed: fatal: Unable to create '/tmp/repo/.git/index.lock': File exists.",
            "git worktree remove failed: fatal: cannot change to '/tmp/missing': No such file or directory",
            "git status failed: git status timed out in /tmp/wt",
            "git status failed: fatal: cannot change to '/Users/u/Documents/x': Operation not permitted",
        ] {
            assert!(
                !is_permanent_cleanup_error(msg, &healthy),
                "expected transient classification for: {msg}"
            );
        }

        // Regular `.git` directory is never flagged as a broken gitfile.
        let standalone = dir.path().join("standalone");
        std::fs::create_dir_all(standalone.join(".git")).unwrap();
        assert!(!has_broken_gitfile(&standalone));

        // Exponential backoff schedule: 30s -> 60s -> 120s -> 240s -> 480s -> capped at 600s.
        assert_eq!(cleanup_retry_delay(1), TimeDelta::seconds(30));
        assert_eq!(cleanup_retry_delay(2), TimeDelta::seconds(60));
        assert_eq!(cleanup_retry_delay(3), TimeDelta::seconds(120));
        assert_eq!(cleanup_retry_delay(4), TimeDelta::seconds(240));
        assert_eq!(cleanup_retry_delay(5), TimeDelta::seconds(480));
        assert_eq!(cleanup_retry_delay(6), CLEANUP_ERROR_BACKOFF_MAX);
        assert_eq!(cleanup_retry_delay(50), CLEANUP_ERROR_BACKOFF_MAX);
    }

    #[tokio::test]
    async fn broken_gitfile_worktree_parks_immediately_with_single_trail_record() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let task: TaskId = "agent-board-872".parse().unwrap();
        let t0 = at();

        let prepared = manager
            .prepare_review(
                &repo,
                Some("github.com/syz51/agent-board"),
                &task,
                "run-broken-gitfile",
                ReviewTarget::None,
                t0,
            )
            .await
            .unwrap()
            .expect("review worktree created");

        // Delete the worktree's `.git/worktrees/<name>` gitdir so `<wt>/.git` becomes a broken
        // gitfile pointing to a missing gitdir (reproducing a live broken-worktree incident).
        let gitfile = std::fs::read_to_string(prepared.handle.path.join(".git")).unwrap();
        let gitdir = PathBuf::from(
            gitfile
                .trim()
                .strip_prefix("gitdir:")
                .expect("worktree .git is a gitfile")
                .trim(),
        );
        assert!(gitdir.exists());
        std::fs::remove_dir_all(&gitdir).unwrap();
        assert!(!gitdir.exists());

        // First `cleanup_ended` tick classifies the error as permanent and parks it immediately.
        let outcomes = manager.cleanup_ended(&BTreeSet::new(), t0).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        match &outcomes[0] {
            CleanupOutcome::ParkedError {
                id,
                permanent,
                attempts,
                trail_path,
                ..
            } => {
                assert_eq!(id, &prepared.handle.id);
                assert!(*permanent);
                assert_eq!(*attempts, 1);
                assert!(trail_path.exists());
            }
            other => panic!("expected ParkedError, got {other:?}"),
        }

        // Worktree directory stays intact on disk (never silently deleted when status is unknown).
        assert!(prepared.handle.path.exists());

        // Persisted record is parked with no scheduled retry.
        let rec = manager.store().get(&prepared.handle.id).unwrap().unwrap();
        assert_eq!(rec.status, WorktreeStatus::CleanupParked);
        assert_eq!(rec.cleanup_attempts, 1);
        assert_eq!(rec.next_cleanup_retry_at, None);
        assert!(rec.last_cleanup_error.is_some());

        // Exactly 1 Trail Rule entry recorded in `worktree-events.jsonl`.
        let trail_path = home.state_dir().join("worktree-events.jsonl");
        let lines: Vec<String> = std::fs::read_to_string(&trail_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 1, "expected 1 trail line, got: {lines:?}");
        assert!(
            lines[0].contains("\"action\":\"cleanup_parked_error\"")
                && lines[0].contains("\"permanent\":true")
                && lines[0].contains("\"attempts\":1"),
            "{}",
            lines[0]
        );

        // Subsequent `cleanup_ended` ticks never retry and never spam `worktree-events.jsonl`.
        for offset_secs in [10, 60, 600, 3600, 86_400] {
            let later = t0 + TimeDelta::seconds(offset_secs);
            let again = manager
                .cleanup_ended(&BTreeSet::new(), later)
                .await
                .unwrap();
            assert!(
                again.is_empty(),
                "parked worktree must not retry at +{offset_secs}s: {again:?}"
            );
        }
        let lines_after: Vec<String> = std::fs::read_to_string(&trail_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines_after.len(), 1, "no duplicate trail entries allowed");

        // Even a direct `cleanup()` call on the already-parked record deduplicates the trail entry.
        let direct = manager
            .cleanup(&prepared.handle.id, t0 + TimeDelta::seconds(90_000))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            direct,
            CleanupOutcome::ParkedError {
                permanent: true,
                attempts: 2,
                ..
            }
        ));
        let lines_after_direct: Vec<String> = std::fs::read_to_string(&trail_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            lines_after_direct.len(),
            1,
            "direct cleanup on unchanged parked error must deduplicate trail entry"
        );
    }

    #[tokio::test]
    async fn transient_cleanup_error_uses_backoff_deduplicates_trail_and_parks_after_cap() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let task: TaskId = "agent-board-938".parse().unwrap();
        let t0 = at();

        let h = manager
            .prepare_worker(
                &repo,
                Some("github.com/syz51/agent-board"),
                &task,
                "run-transient",
                t0,
            )
            .await
            .unwrap()
            .unwrap();

        // Point `repo_root` at a missing directory so `git status` succeeds (clean worktree)
        // while `git worktree remove` fails with a non-permanent `cannot change to` error.
        let missing_a = dir.path().join("temporarily-missing-a");
        let mut rec = manager.store().get(&h.id).unwrap().unwrap();
        rec.repo_root = missing_a.clone();
        manager.store().upsert(rec).unwrap();

        let trail_path = home.state_dir().join("worktree-events.jsonl");
        let read_lines = || -> Vec<String> {
            std::fs::read_to_string(&trail_path)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect()
        };

        // Attempt 1 at t0: records first `cleanup_skipped_error` and schedules +30s backoff.
        let out1 = manager.cleanup_ended(&BTreeSet::new(), t0).await.unwrap();
        assert_eq!(out1.len(), 1);
        assert!(matches!(out1[0], CleanupOutcome::SkippedError { .. }));
        let rec1 = manager.store().get(&h.id).unwrap().unwrap();
        assert_eq!(rec1.status, WorktreeStatus::CleanupError);
        assert_eq!(rec1.cleanup_attempts, 1);
        assert_eq!(
            rec1.next_cleanup_retry_at,
            Some(t0 + TimeDelta::seconds(30))
        );
        let lines = read_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("\"action\":\"cleanup_skipped_error\""));

        // Ticks before backoff elapses do not retry or append trail records.
        for delta in [1, 10, 29] {
            let skipped = manager
                .cleanup_ended(&BTreeSet::new(), t0 + TimeDelta::seconds(delta))
                .await
                .unwrap();
            assert!(
                skipped.is_empty(),
                "must respect backoff at +{delta}s: {skipped:?}"
            );
        }
        assert_eq!(
            manager
                .store()
                .get(&h.id)
                .unwrap()
                .unwrap()
                .cleanup_attempts,
            1
        );
        assert_eq!(read_lines().len(), 1);

        // Attempt 2 at t1 = t0 + 30s with the SAME error: backs off +60s and deduplicates trail.
        let t1 = t0 + TimeDelta::seconds(30);
        let out2 = manager.cleanup_ended(&BTreeSet::new(), t1).await.unwrap();
        assert_eq!(out2.len(), 1);
        assert!(matches!(out2[0], CleanupOutcome::SkippedError { .. }));
        let rec2 = manager.store().get(&h.id).unwrap().unwrap();
        assert_eq!(rec2.status, WorktreeStatus::CleanupError);
        assert_eq!(rec2.cleanup_attempts, 2);
        assert_eq!(
            rec2.next_cleanup_retry_at,
            Some(t1 + TimeDelta::seconds(60))
        );
        assert_eq!(
            read_lines().len(),
            1,
            "identical repeated error must not duplicate cleanup_skipped_error"
        );

        // Attempt 3 at t2 = t1 + 60s with a DIFFERENT error cause: records new cause once.
        let missing_b = dir.path().join("temporarily-missing-b");
        let mut rec_change = manager.store().get(&h.id).unwrap().unwrap();
        rec_change.repo_root = missing_b;
        manager.store().upsert(rec_change).unwrap();

        let t2 = t1 + TimeDelta::seconds(60);
        let out3 = manager.cleanup_ended(&BTreeSet::new(), t2).await.unwrap();
        assert_eq!(out3.len(), 1);
        assert!(matches!(out3[0], CleanupOutcome::SkippedError { .. }));
        let rec3 = manager.store().get(&h.id).unwrap().unwrap();
        assert_eq!(rec3.cleanup_attempts, 3);
        assert_eq!(
            rec3.next_cleanup_retry_at,
            Some(t2 + TimeDelta::seconds(120))
        );
        assert_eq!(
            read_lines().len(),
            2,
            "changed error cause must write a new Trail Rule entry"
        );

        // Attempt 4 at t3 = t2 + 120s with same error as attempt 3: deduplicated, backs off +240s.
        let t3 = t2 + TimeDelta::seconds(120);
        let out4 = manager.cleanup_ended(&BTreeSet::new(), t3).await.unwrap();
        assert_eq!(out4.len(), 1);
        assert!(matches!(out4[0], CleanupOutcome::SkippedError { .. }));
        let rec4 = manager.store().get(&h.id).unwrap().unwrap();
        assert_eq!(rec4.cleanup_attempts, 4);
        assert_eq!(
            rec4.next_cleanup_retry_at,
            Some(t3 + TimeDelta::seconds(240))
        );
        assert_eq!(read_lines().len(), 2);

        // Attempt 5 at t4 = t3 + 240s hits CLEANUP_ERROR_MAX_ATTEMPTS: parks and records terminal event.
        let t4 = t3 + TimeDelta::seconds(240);
        let out5 = manager.cleanup_ended(&BTreeSet::new(), t4).await.unwrap();
        assert_eq!(out5.len(), 1);
        assert!(matches!(
            out5[0],
            CleanupOutcome::ParkedError {
                permanent: false,
                attempts: CLEANUP_ERROR_MAX_ATTEMPTS,
                ..
            }
        ));
        let rec5 = manager.store().get(&h.id).unwrap().unwrap();
        assert_eq!(rec5.status, WorktreeStatus::CleanupParked);
        assert_eq!(rec5.cleanup_attempts, CLEANUP_ERROR_MAX_ATTEMPTS);
        assert_eq!(rec5.next_cleanup_retry_at, None);

        let final_lines = read_lines();
        assert_eq!(final_lines.len(), 3, "{final_lines:?}");
        assert!(
            final_lines[2].contains("\"action\":\"cleanup_parked_error\"")
                && final_lines[2].contains("\"permanent\":false")
                && final_lines[2].contains("\"attempts\":5"),
            "{}",
            final_lines[2]
        );

        // Subsequent ticks never retry or grow `worktree-events.jsonl`.
        for extra_secs in [30, 600, 86_400] {
            let none = manager
                .cleanup_ended(&BTreeSet::new(), t4 + TimeDelta::seconds(extra_secs))
                .await
                .unwrap();
            assert!(none.is_empty());
        }
        assert_eq!(read_lines().len(), 3);
    }

    #[tokio::test]
    async fn transient_cleanup_error_recovers_once_backoff_elapses() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home);
        let task: TaskId = "agent-board-939".parse().unwrap();
        let t0 = at();

        let h = manager
            .prepare_worker(
                &repo,
                Some("github.com/syz51/agent-board"),
                &task,
                "run-recover",
                t0,
            )
            .await
            .unwrap()
            .unwrap();

        // Trigger one transient failure.
        let mut rec = manager.store().get(&h.id).unwrap().unwrap();
        rec.repo_root = dir.path().join("temporarily-missing");
        manager.store().upsert(rec).unwrap();
        let first = manager.cleanup_ended(&BTreeSet::new(), t0).await.unwrap();
        assert!(matches!(first[0], CleanupOutcome::SkippedError { .. }));

        // Heal the transient failure before the backoff expires.
        let mut healed = manager.store().get(&h.id).unwrap().unwrap();
        healed.repo_root = repo;
        manager.store().upsert(healed).unwrap();

        // Still inside backoff window -> skipped.
        assert!(
            manager
                .cleanup_ended(&BTreeSet::new(), t0 + TimeDelta::seconds(15))
                .await
                .unwrap()
                .is_empty()
        );

        // Once backoff elapses -> retries and removes the worktree cleanly.
        let recovered = manager
            .cleanup_ended(&BTreeSet::new(), t0 + TimeDelta::seconds(30))
            .await
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert!(matches!(recovered[0], CleanupOutcome::Removed { .. }));
        assert!(!h.path.exists());
        assert_eq!(manager.store().get(&h.id).unwrap(), None);
    }

    #[tokio::test]
    async fn cow_clone_dir_handles_isolation_mtimes_and_invalid_sources() {
        let dir = tempfile::tempdir().unwrap();
        let src_target = dir.path().join("src").join("target");
        let dst_dir = dir.path().join("dst");
        std::fs::create_dir_all(&dst_dir).unwrap();
        let dst_target = dst_dir.join("target");

        // Missing source.
        assert_eq!(
            cow_clone_dir(&src_target, &dst_target).await,
            CowCloneOutcome::SourceMissing
        );

        // Empty source directory is skipped.
        std::fs::create_dir_all(&src_target).unwrap();
        assert_eq!(
            cow_clone_dir(&src_target, &dst_target).await,
            CowCloneOutcome::SourceEmpty
        );

        // Symlinked source is refused.
        #[cfg(unix)]
        {
            let link_target = dir.path().join("link_target");
            std::os::unix::fs::symlink(&src_target, &link_target).unwrap();
            assert!(matches!(
                cow_clone_dir(&link_target, &dst_target).await,
                CowCloneOutcome::SkippedInvalidSource { .. }
            ));
        }

        // Populate source with a nested artifact.
        let artifact = src_target.join("debug").join("deps").join("libdemo.rlib");
        std::fs::create_dir_all(artifact.parent().unwrap()).unwrap();
        std::fs::write(&artifact, b"compiled-bytes-v1").unwrap();
        let src_meta = std::fs::metadata(&artifact).unwrap();

        let outcome = cow_clone_dir(&src_target, &dst_target).await;
        if cfg!(target_os = "macos") {
            assert_eq!(
                outcome,
                CowCloneOutcome::Cloned,
                "expected APFS CoW clone to succeed on macOS"
            );
        }
        match outcome {
            CowCloneOutcome::Cloned => {
                let dst_artifact = dst_target.join("debug").join("deps").join("libdemo.rlib");
                assert_eq!(std::fs::read(&dst_artifact).unwrap(), b"compiled-bytes-v1");
                let dst_meta = std::fs::metadata(&dst_artifact).unwrap();
                assert_eq!(
                    src_meta.modified().unwrap(),
                    dst_meta.modified().unwrap(),
                    "CoW clone must preserve mtimes for Cargo fingerprinting"
                );
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt as _;
                    assert_ne!(
                        src_meta.ino(),
                        dst_meta.ino(),
                        "CoW clone must never share the same mutable inode"
                    );
                }
                // Mutating the clone must never mutate the source.
                std::fs::write(&dst_artifact, b"review-mutated").unwrap();
                assert_eq!(std::fs::read(&artifact).unwrap(), b"compiled-bytes-v1");

                // Calling again when dst already exists does not clobber dst.
                assert_eq!(
                    cow_clone_dir(&src_target, &dst_target).await,
                    CowCloneOutcome::DestinationExists
                );
            }
            CowCloneOutcome::Unsupported { .. } => {
                // Non-reflink filesystem (e.g. Linux ext4 CI): must refuse without partial files.
                assert!(!dst_target.exists());
                let leftover: Vec<_> = std::fs::read_dir(&dst_dir)
                    .unwrap()
                    .filter_map(|e| e.ok())
                    .collect();
                assert!(
                    leftover.is_empty(),
                    "failed CoW clone left staging artifacts behind: {leftover:?}"
                );
            }
            other => panic!("unexpected cow_clone_dir outcome: {other:?}"),
        }
    }

    #[tokio::test]
    async fn worktree_manager_build_cache_reuse_missing_rereview_and_prune() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone()).with_test_copy_fallback();
        let task: TaskId = "agent-board-506".parse().unwrap();
        let slug = "github.com-org-agent-board";
        let t1: Timestamp = "2026-12-22T10:00:00Z".parse().unwrap();
        let t2: Timestamp = "2026-12-22T10:05:00Z".parse().unwrap();
        let t3: Timestamp = "2026-12-22T10:10:00Z".parse().unwrap();

        // Commit `.gitignore` ignoring `/target` and a PR branch on origin.
        std::fs::write(repo.join(".gitignore"), "/target\n").unwrap();
        std::fs::write(repo.join("tracked.txt"), "pr-head-v1\n").unwrap();
        run(&repo, &["checkout", "-b", "task/agent-board-506"]);
        run(&repo, &["add", ".gitignore", "tracked.txt"]);
        run(&repo, &["commit", "-m", "pr head"]);
        run(&repo, &["push", "-u", "origin", "task/agent-board-506"]);
        run(&repo, &["checkout", "main"]);

        // 1. Worker worktree builds into `target/` AND leaves dirty + untracked source files.
        let worker_spec = NewWorktree {
            base: "origin/task/agent-board-506".to_owned(),
            branch: "task/agent-board-506-work".to_owned(),
        };
        let worker_wt = manager
            .create(
                &repo,
                Some(slug),
                "run-worker-1",
                &worker_spec,
                WorktreePurpose::Worker,
                t1,
            )
            .await
            .unwrap();
        let worker_artifact = worker_wt
            .path
            .join("target")
            .join("debug")
            .join("deps")
            .join("libworker.rlib");
        std::fs::create_dir_all(worker_artifact.parent().unwrap()).unwrap();
        std::fs::write(&worker_artifact, b"worker-build-v1").unwrap();
        std::fs::write(worker_wt.path.join("tracked.txt"), "dirty-worker-edit\n").unwrap();
        std::fs::write(
            worker_wt.path.join("untracked_worker_only.rs"),
            "fn secret() {}\n",
        )
        .unwrap();

        // 2. Review #1 seeds ONLY `target/` from the live worker worktree, preserving exact PR head.
        let rev1 = manager
            .prepare_review(
                &repo,
                Some(slug),
                &task,
                "run-review-1",
                ReviewTarget::PullRequest("task/agent-board-506"),
                t2,
            )
            .await
            .unwrap()
            .expect("review 1 worktree");
        let seeded = manager
            .seed_review_target(
                &rev1.handle.path,
                &repo,
                &[BuildCacheCandidate {
                    target_dir: worker_wt.path.join("target"),
                    source_label: "worker worktree (run-worker-1)".to_owned(),
                    updated_at: t1,
                }],
                t2,
            )
            .await
            .unwrap();
        assert!(matches!(seeded, BuildCacheSeedOutcome::Seeded { .. }));
        assert_eq!(
            std::fs::read(
                rev1.handle
                    .path
                    .join("target")
                    .join("debug")
                    .join("deps")
                    .join("libworker.rlib")
            )
            .unwrap(),
            b"worker-build-v1"
        );
        // PR head source isolation: no tracked edit or untracked file from worker leaked in.
        assert_eq!(
            std::fs::read_to_string(rev1.handle.path.join("tracked.txt")).unwrap(),
            "pr-head-v1\n"
        );
        assert!(!rev1.handle.path.join("untracked_worker_only.rs").exists());
        let status = std::process::Command::new("git")
            .args([
                "-C",
                rev1.handle.path.to_str().unwrap(),
                "status",
                "--porcelain",
            ])
            .output()
            .unwrap();
        assert!(
            status.stdout.is_empty(),
            "review worktree must remain git-clean after target/ seeding: {}",
            String::from_utf8_lossy(&status.stdout)
        );

        // 3. Missing worker worktree or worktree without `target/` -> NotSeeded, clean build as today.
        let rev_missing = manager
            .prepare_review(
                &repo,
                Some(slug),
                &task,
                "run-review-missing",
                ReviewTarget::PullRequest("task/agent-board-506"),
                t2,
            )
            .await
            .unwrap()
            .expect("missing-source review worktree");
        let empty_wt = dir.path().join("worker-without-target");
        std::fs::create_dir_all(&empty_wt).unwrap();
        let not_seeded = manager
            .seed_review_target(
                &rev_missing.handle.path,
                &repo,
                &[
                    BuildCacheCandidate {
                        target_dir: dir.path().join("gone-worker").join("target"),
                        source_label: "missing worker".to_owned(),
                        updated_at: t2,
                    },
                    BuildCacheCandidate {
                        target_dir: empty_wt.join("target"),
                        source_label: "worker without target".to_owned(),
                        updated_at: t1,
                    },
                    // Shared repo_root target must never be used.
                    BuildCacheCandidate {
                        target_dir: repo.join("target"),
                        source_label: "shared repo root".to_owned(),
                        updated_at: t2,
                    },
                ],
                t2,
            )
            .await
            .unwrap();
        assert!(matches!(
            not_seeded,
            BuildCacheSeedOutcome::NotSeeded { .. }
        ));
        assert!(!rev_missing.handle.path.join("target").exists());

        // 4. Re-review: Review #1 writes an updated artifact, stashes before cleanup, both
        //    worker and Review #1 worktrees are gone -> Review #2 still reuses Review #1's cache!
        std::fs::write(
            rev1.handle
                .path
                .join("target")
                .join("debug")
                .join("deps")
                .join("libreview1.rlib"),
            b"review1-build-v2",
        )
        .unwrap();
        let stashed = manager
            .stash_build_cache(slug, &task, &rev1.handle.path, "review", "run-review-1", t2)
            .await
            .unwrap();
        assert!(matches!(stashed, BuildCacheStashOutcome::Stashed { .. }));
        manager.cleanup(&rev1.handle.id, t2).await.unwrap();
        assert!(!rev1.handle.path.exists());

        let stashed_cand = manager
            .task_build_cache_candidate(slug, &task)
            .expect("stashed build cache candidate");
        let rev2 = manager
            .prepare_review(
                &repo,
                Some(slug),
                &task,
                "run-review-2",
                ReviewTarget::PullRequest("task/agent-board-506"),
                t3,
            )
            .await
            .unwrap()
            .expect("review 2 worktree");
        let seeded2 = manager
            .seed_review_target(
                &rev2.handle.path,
                &repo,
                &[
                    BuildCacheCandidate {
                        target_dir: rev1.handle.path.join("target"),
                        source_label: "gone review 1".to_owned(),
                        updated_at: t2,
                    },
                    stashed_cand,
                ],
                t3,
            )
            .await
            .unwrap();
        assert!(matches!(seeded2, BuildCacheSeedOutcome::Seeded { .. }));
        assert_eq!(
            std::fs::read(
                rev2.handle
                    .path
                    .join("target")
                    .join("debug")
                    .join("deps")
                    .join("libreview1.rlib")
            )
            .unwrap(),
            b"review1-build-v2"
        );

        // 5. Pruning removes expired entries past BUILD_CACHE_TTL and caps per-repo count.
        let pruned_early = manager
            .prune_build_cache(t2 + TimeDelta::hours(1))
            .await
            .unwrap();
        assert_eq!(pruned_early, 0);
        let pruned_late = manager
            .prune_build_cache(t2 + BUILD_CACHE_TTL + TimeDelta::seconds(1))
            .await
            .unwrap();
        assert_eq!(pruned_late, 1);
        assert!(manager.task_build_cache_candidate(slug, &task).is_none());

        // Per-repo cap eviction keeps only BUILD_CACHE_MAX_PER_REPO newest slots.
        for i in 0..(BUILD_CACHE_MAX_PER_REPO + 2) {
            let tid: TaskId = format!("agent-board-{}", 900 + i).parse().unwrap();
            let stamp = t3 + TimeDelta::minutes(i as i64);
            let out = manager
                .stash_build_cache(slug, &tid, &rev2.handle.path, "review", "run-cap", stamp)
                .await
                .unwrap();
            assert!(matches!(out, BuildCacheStashOutcome::Stashed { .. }));
        }
        let surviving = (0..(BUILD_CACHE_MAX_PER_REPO + 2))
            .filter(|i| {
                let tid: TaskId = format!("agent-board-{}", 900 + i).parse().unwrap();
                manager.task_build_cache_candidate(slug, &tid).is_some()
            })
            .count();
        assert_eq!(surviving, BUILD_CACHE_MAX_PER_REPO);
    }

    #[tokio::test]
    async fn seeded_review_worktree_reuses_real_cargo_dependency_build() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let dep_dir = dir.path().join("dummy-dep");
        std::fs::create_dir_all(dep_dir.join("src")).unwrap();
        std::fs::write(
            dep_dir.join("Cargo.toml"),
            "[package]\nname = \"dummy-dep\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        std::fs::write(dep_dir.join("src/lib.rs"), "pub fn val() -> u32 { 42 }\n").unwrap();

        let repo = clone(dir.path(), "main");
        std::fs::write(repo.join(".gitignore"), "/target\n").unwrap();
        std::fs::create_dir_all(repo.join("src")).unwrap();
        std::fs::write(
            repo.join("Cargo.toml"),
            format!(
                "[package]\nname = \"demo-app\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[dependencies]\ndummy-dep = {{ path = {:?} }}\n",
                dep_dir
            ),
        )
        .unwrap();
        std::fs::write(
            repo.join("src/main.rs"),
            "fn main() { let _ = dummy_dep::val(); }\n",
        )
        .unwrap();
        run(&repo, &["checkout", "-b", "task/agent-board-506"]);
        run(&repo, &["add", ".gitignore", "Cargo.toml", "src/main.rs"]);
        run(&repo, &["commit", "-m", "add demo cargo app"]);
        run(&repo, &["push", "-u", "origin", "task/agent-board-506"]);
        run(&repo, &["checkout", "main"]);

        // Use production CowOnly manager (no test copy fallback) so macOS exercises real APFS CoW.
        let manager = WorktreeManager::for_home(home);
        let task: TaskId = "agent-board-506".parse().unwrap();
        let slug = "github.com-org-demo";
        let t1: Timestamp = "2026-12-22T11:00:00Z".parse().unwrap();
        let t2: Timestamp = "2026-12-22T11:01:00Z".parse().unwrap();

        let worker_wt = manager
            .create(
                &repo,
                Some(slug),
                "worker-cargo-1",
                &NewWorktree {
                    base: "origin/task/agent-board-506".to_owned(),
                    branch: "task/agent-board-506-worker".to_owned(),
                },
                WorktreePurpose::Worker,
                t1,
            )
            .await
            .unwrap();
        let worker_check = std::process::Command::new("cargo")
            .arg("check")
            .current_dir(&worker_wt.path)
            .output()
            .unwrap();
        assert!(
            worker_check.status.success(),
            "worker cargo check failed: {}",
            String::from_utf8_lossy(&worker_check.stderr)
        );
        let worker_stderr = String::from_utf8_lossy(&worker_check.stderr);
        assert!(
            worker_stderr.contains("Checking dummy-dep"),
            "expected worker build to compile dummy-dep: {worker_stderr}"
        );
        // Dirty worker source file that must NEVER affect the review worktree.
        std::fs::write(
            worker_wt.path.join("src/main.rs"),
            "fn main() { unpushed_worker_garbage(); }\n",
        )
        .unwrap();

        let rev_wt = manager
            .prepare_review(
                &repo,
                Some(slug),
                &task,
                "review-cargo-1",
                ReviewTarget::PullRequest("task/agent-board-506"),
                t2,
            )
            .await
            .unwrap()
            .expect("review worktree");
        let seed_outcome = manager
            .seed_review_target(
                &rev_wt.handle.path,
                &repo,
                &[BuildCacheCandidate {
                    target_dir: worker_wt.path.join("target"),
                    source_label: "worker worktree".to_owned(),
                    updated_at: t1,
                }],
                t2,
            )
            .await
            .unwrap();
        if cfg!(target_os = "macos") {
            assert!(
                matches!(seed_outcome, BuildCacheSeedOutcome::Seeded { .. }),
                "expected real APFS CoW seeding on macOS, got {seed_outcome:?}"
            );
        }
        if matches!(seed_outcome, BuildCacheSeedOutcome::Seeded { .. }) {
            let review_check = std::process::Command::new("cargo")
                .arg("check")
                .current_dir(&rev_wt.handle.path)
                .output()
                .unwrap();
            assert!(
                review_check.status.success(),
                "review cargo check failed: {}",
                String::from_utf8_lossy(&review_check.stderr)
            );
            let review_stderr = String::from_utf8_lossy(&review_check.stderr);
            assert!(
                !review_stderr.contains("Checking dummy-dep"),
                "expected review build to reuse dummy-dep from CoW-cloned target/: {review_stderr}"
            );

            // Prove review actually compiles its own sources: breaking review src/main.rs fails.
            std::fs::write(
                rev_wt.handle.path.join("src/main.rs"),
                "fn main() { broken_review_ident(); }\n",
            )
            .unwrap();
            let broken_check = std::process::Command::new("cargo")
                .arg("check")
                .current_dir(&rev_wt.handle.path)
                .output()
                .unwrap();
            assert!(
                !broken_check.status.success(),
                "review cargo check must fail when review worktree source is broken"
            );
        }
    }

    #[tokio::test]
    async fn cleanup_empty_worker_worktree_removes_clean_daemon_worktree_and_frees_branch() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let task: TaskId = "agent-board-668".parse().unwrap();
        let t1: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        let t2: Timestamp = "2026-12-22T12:01:00Z".parse().unwrap();

        let handle = manager
            .prepare_worker(&repo, Some("org/repo"), &task, "run-worker-1", t1)
            .await
            .unwrap()
            .expect("worker worktree");
        assert_eq!(handle.branch, "task/agent-board-668");
        assert!(handle.path.exists());

        let outcome = manager
            .cleanup_empty_worker_worktree(
                &EmptyWorkerCleanup {
                    repo_root: &repo,
                    branch: &handle.branch,
                    base: Some(&handle.base),
                    worktree_id: Some(&handle.id),
                    worktree_path: Some(&handle.path),
                },
                t2,
            )
            .await
            .unwrap();
        assert_eq!(
            outcome,
            EmptyWorkerCleanupOutcome::Removed {
                branch: "task/agent-board-668".to_owned(),
                worktree_path: Some(handle.path.clone()),
                worktree_removed: true,
                branch_deleted: true,
            }
        );
        assert!(!handle.path.exists(), "worktree directory must be removed");
        assert!(
            !has_ref(&repo, "refs/heads/task/agent-board-668")
                .await
                .unwrap(),
            "local task/<id> branch must be deleted"
        );
        assert!(manager.records().unwrap().is_empty());

        // Next worker for the same task gets `task/agent-board-668` without a timestamp suffix.
        let next = worker_worktree(&repo, &task, t2)
            .await
            .unwrap()
            .expect("next worker worktree");
        assert_eq!(next.branch, "task/agent-board-668");

        let events =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"empty_worker_worktree_removed\""),
            "expected removal trail event: {events}"
        );
    }

    #[tokio::test]
    async fn cleanup_empty_worker_worktree_discovers_external_worktree_and_allows_pushed_tip() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home);
        let t1: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();

        let ext_wt = dir.path().join("t3-wt-668");
        run(
            &repo,
            &[
                "worktree",
                "add",
                "-b",
                "task/agent-board-668",
                ext_wt.to_str().unwrap(),
                "origin/main",
            ],
        );
        std::fs::write(ext_wt.join("pushed.txt"), "pushed\n").unwrap();
        run(&ext_wt, &["add", "pushed.txt"]);
        run(&ext_wt, &["commit", "-m", "pushed commit"]);
        run(&ext_wt, &["push", "origin", "task/agent-board-668"]);

        // Pass `worktree_id: None, worktree_path: None` so discovery uses `git worktree list`.
        let outcome = manager
            .cleanup_empty_worker_worktree(
                &EmptyWorkerCleanup {
                    repo_root: &repo,
                    branch: "task/agent-board-668",
                    base: Some("origin/main"),
                    worktree_id: None,
                    worktree_path: None,
                },
                t1,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                outcome,
                EmptyWorkerCleanupOutcome::Removed {
                    worktree_removed: true,
                    branch_deleted: true,
                    ..
                }
            ),
            "pushed tip held by origin should allow cleanup, got {outcome:?}"
        );
        assert!(!ext_wt.exists());
        assert!(
            !has_ref(&repo, "refs/heads/task/agent-board-668")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn cleanup_empty_worker_worktree_keeps_dirty_and_unpushed_across_cleanup_ended() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let task_dirty: TaskId = "agent-board-668".parse().unwrap();
        let task_unpushed: TaskId = "agent-board-669".parse().unwrap();
        let t1: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        let t2: Timestamp = "2026-12-22T12:05:00Z".parse().unwrap();

        let dirty_wt = manager
            .prepare_worker(&repo, Some("org/repo"), &task_dirty, "run-dirty", t1)
            .await
            .unwrap()
            .unwrap();
        std::fs::write(dirty_wt.path.join("untracked.txt"), "wip\n").unwrap();

        let dirty_out = manager
            .cleanup_empty_worker_worktree(
                &EmptyWorkerCleanup {
                    repo_root: &repo,
                    branch: &dirty_wt.branch,
                    base: Some(&dirty_wt.base),
                    worktree_id: Some(&dirty_wt.id),
                    worktree_path: Some(&dirty_wt.path),
                },
                t1,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                dirty_out,
                EmptyWorkerCleanupOutcome::KeptDirty { dirty_count: 1, .. }
            ),
            "expected KeptDirty, got {dirty_out:?}"
        );
        assert!(dirty_wt.path.exists());
        assert!(
            has_ref(&repo, "refs/heads/task/agent-board-668")
                .await
                .unwrap()
        );

        let unpushed_wt = manager
            .prepare_worker(&repo, Some("org/repo"), &task_unpushed, "run-unpushed", t1)
            .await
            .unwrap()
            .unwrap();
        std::fs::write(unpushed_wt.path.join("local.txt"), "committed locally\n").unwrap();
        run(&unpushed_wt.path, &["add", "local.txt"]);
        run(&unpushed_wt.path, &["commit", "-m", "local unpushed work"]);

        let unpushed_out = manager
            .cleanup_empty_worker_worktree(
                &EmptyWorkerCleanup {
                    repo_root: &repo,
                    branch: &unpushed_wt.branch,
                    base: Some(&unpushed_wt.base),
                    worktree_id: Some(&unpushed_wt.id),
                    worktree_path: Some(&unpushed_wt.path),
                },
                t1,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                unpushed_out,
                EmptyWorkerCleanupOutcome::KeptUnpushed {
                    unpushed_commits: 1,
                    ..
                }
            ),
            "expected KeptUnpushed, got {unpushed_out:?}"
        );
        assert!(unpushed_wt.path.exists());
        assert!(
            has_ref(&repo, "refs/heads/task/agent-board-669")
                .await
                .unwrap()
        );
        assert_eq!(
            manager
                .store()
                .get(&unpushed_wt.id)
                .unwrap()
                .unwrap()
                .status,
            WorktreeStatus::Kept
        );

        // Subsequent `cleanup_ended` must NOT remove either the DirtySkipped or Kept worktree.
        let ended = manager.cleanup_ended(&BTreeSet::new(), t2).await.unwrap();
        assert!(
            ended.is_empty(),
            "cleanup_ended must skip DirtySkipped and Kept records: {ended:?}"
        );
        assert!(dirty_wt.path.exists());
        assert!(unpushed_wt.path.exists());
    }

    #[tokio::test]
    async fn cleanup_empty_worker_worktree_refuses_non_task_branch_and_records_broken_gitfile() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let t1: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();

        // Refuses non-task/* branches (e.g. main or review/*).
        let non_task = manager
            .cleanup_empty_worker_worktree(
                &EmptyWorkerCleanup {
                    repo_root: &repo,
                    branch: "review/agent-board-668",
                    base: Some("origin/main"),
                    worktree_id: None,
                    worktree_path: None,
                },
                t1,
            )
            .await
            .unwrap();
        assert!(matches!(non_task, EmptyWorkerCleanupOutcome::Failed { .. }));

        // Broken `.git` gitfile produces Failed and records trail event without deleting branch.
        let task: TaskId = "agent-board-670".parse().unwrap();
        let broken_wt = manager
            .prepare_worker(&repo, Some("org/repo"), &task, "run-broken", t1)
            .await
            .unwrap()
            .unwrap();
        std::fs::write(
            broken_wt.path.join(".git"),
            "gitdir: /nonexistent/broken/gitdir\n",
        )
        .unwrap();
        let broken_out = manager
            .cleanup_empty_worker_worktree(
                &EmptyWorkerCleanup {
                    repo_root: &repo,
                    branch: &broken_wt.branch,
                    base: Some(&broken_wt.base),
                    worktree_id: Some(&broken_wt.id),
                    worktree_path: Some(&broken_wt.path),
                },
                t1,
            )
            .await
            .unwrap();
        assert!(matches!(
            broken_out,
            EmptyWorkerCleanupOutcome::Failed { .. }
        ));
        assert!(broken_wt.path.exists());
        assert!(
            has_ref(&repo, "refs/heads/task/agent-board-670")
                .await
                .unwrap()
        );
        let events =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(events.contains("\"action\":\"empty_worker_cleanup_failed\""));
    }

    #[derive(Clone, Default)]
    struct TestLogBuf(Arc<Mutex<Vec<u8>>>);

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for TestLogBuf {
        type Writer = TestLogWriter;
        fn make_writer(&'a self) -> Self::Writer {
            TestLogWriter(Arc::clone(&self.0))
        }
    }

    struct TestLogWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for TestLogWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn capture_test_warns() -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
        let buf = TestLogBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(buf.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (buf.0, guard)
    }

    #[tokio::test]
    async fn worker_worktree_with_target_prefers_pr_head_and_task_branches_over_default_base() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");

        // Create a configured working branch `fork`, a PR head branch `feat/pr-62`,
        // a noted timestamped branch, and a canonical task branch on origin only.
        run(&origin, &["checkout", "-b", "fork"]);
        std::fs::write(origin.join("fork.txt"), "fork\n").unwrap();
        run(&origin, &["add", "fork.txt"]);
        run(&origin, &["commit", "--quiet", "-m", "fork commit"]);

        run(&origin, &["checkout", "-b", "feat/pr-62"]);
        std::fs::write(origin.join("pr.txt"), "pr-62\n").unwrap();
        run(&origin, &["add", "pr.txt"]);
        run(&origin, &["commit", "--quiet", "-m", "pr commit"]);

        run(&origin, &["checkout", "-b", "task/app-30", "fork"]);
        std::fs::write(origin.join("task.txt"), "canonical\n").unwrap();
        run(&origin, &["add", "task.txt"]);
        run(
            &origin,
            &["commit", "--quiet", "-m", "canonical task commit"],
        );

        run(
            &origin,
            &["checkout", "-b", "task/app-30-20261108-120000", "fork"],
        );
        std::fs::write(origin.join("noted.txt"), "noted\n").unwrap();
        run(&origin, &["add", "noted.txt"]);
        run(&origin, &["commit", "--quiet", "-m", "noted task commit"]);
        run(&origin, &["checkout", "main"]);

        // Pre-create local `task/app-30` to confirm collision suffixing still applies.
        run(&repo, &["branch", "task/app-30", "origin/main"]);

        let task: TaskId = "app-30".parse().unwrap();

        // 1. Open PR target beats configured `base_branch = Some("fork")`.
        let on_pr = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::PullRequest("feat/pr-62"),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(on_pr.source, WorkerBase::PullRequest);
        assert_eq!(on_pr.fetch_error, None);
        assert_eq!(on_pr.worktree.base, "origin/feat/pr-62");
        assert_eq!(on_pr.worktree.branch, "task/app-30-20261108-132005");
        run(&repo, &["rev-parse", "--verify", "origin/feat/pr-62"]);

        // 2. Noted worker branch takes precedence over canonical `task/<id>` when both exist.
        let candidates = vec![
            "task/app-30-20261108-120000".to_owned(),
            "task/app-30".to_owned(),
        ];
        let on_noted = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::TaskBranches(&candidates),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(on_noted.source, WorkerBase::TaskBranch);
        assert_eq!(on_noted.fetch_error, None);
        assert_eq!(on_noted.worktree.base, "origin/task/app-30-20261108-120000");

        // 3. When noted branch is absent on origin, falls back to canonical `origin/task/<id>`.
        let missing_noted = vec![
            "task/app-30-20261108-000000".to_owned(),
            "task/app-30".to_owned(),
        ];
        let on_canonical = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::TaskBranches(&missing_noted),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(on_canonical.source, WorkerBase::TaskBranch);
        assert_eq!(on_canonical.fetch_error, None);
        assert_eq!(on_canonical.worktree.base, "origin/task/app-30");

        // 4. Fresh task whose remote branch does not exist falls back cleanly to configured base
        // without warning.
        let fresh_task: TaskId = "app-99".parse().unwrap();
        let fresh_candidates = vec!["task/app-99".to_owned()];
        let (logs, guard) = capture_test_warns();
        let fresh = worker_worktree_with_target(
            &repo,
            &fresh_task,
            WorkerTarget::TaskBranches(&fresh_candidates),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(guard);
        let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            warn_text.is_empty(),
            "fresh task without remote branch should not warn: {warn_text:?}"
        );
        assert_eq!(fresh.source, WorkerBase::DefaultBase);
        assert_eq!(fresh.fetch_error, None);
        assert_eq!(fresh.worktree.base, "origin/fork");
        assert_eq!(fresh.worktree.branch, "task/app-99");

        // 5. Invalid PR head name warns and falls back to configured base.
        let (logs, guard) = capture_test_warns();
        let invalid = worker_worktree_with_target(
            &repo,
            &fresh_task,
            WorkerTarget::PullRequest("--upload-pack=evil"),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(guard);
        let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            warn_text.contains("invalid PR head branch name"),
            "expected warning for invalid PR head branch name, got: {warn_text:?}"
        );
        assert_eq!(invalid.source, WorkerBase::DefaultBase);
        assert!(invalid.fetch_error.is_some());
        assert_eq!(invalid.worktree.base, "origin/fork");
    }

    #[tokio::test]
    async fn worker_worktree_with_target_warns_and_falls_back_cleanly_on_fetch_failure() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");

        run(&origin, &["checkout", "-b", "fork"]);
        run(
            &origin,
            &["commit", "--quiet", "--allow-empty", "-m", "fork"],
        );
        run(&origin, &["checkout", "-b", "feat/pr-62"]);
        run(
            &origin,
            &["commit", "--quiet", "--allow-empty", "-m", "pr-62"],
        );
        run(&origin, &["checkout", "-b", "task/app-40", "fork"]);
        run(
            &origin,
            &["commit", "--quiet", "--allow-empty", "-m", "task-40"],
        );
        run(&origin, &["checkout", "main"]);

        // Populate local remote-tracking refs for `fork`, `feat/pr-62`, and `task/app-40`,
        // then break the `origin` remote URL so subsequent fetches fail.
        run(
            &repo,
            &[
                "fetch",
                "--quiet",
                "origin",
                "fork",
                "feat/pr-62",
                "task/app-40",
            ],
        );
        run(
            &repo,
            &[
                "remote",
                "set-url",
                "origin",
                &dir.path().join("missing-origin").to_string_lossy(),
            ],
        );

        let task: TaskId = "app-40".parse().unwrap();

        // 1. PR fetch failure with existing local `origin/<head>`: warns and reuses local ref.
        let (logs, guard) = capture_test_warns();
        let pr_local = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::PullRequest("feat/pr-62"),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(guard);
        let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            warn_text.contains("origin/feat/pr-62") && warn_text.contains("existing local"),
            "expected warn mentioning local fallback ref, got: {warn_text:?}"
        );
        assert_eq!(pr_local.source, WorkerBase::PullRequest);
        assert_eq!(pr_local.worktree.base, "origin/feat/pr-62");
        assert!(pr_local.fetch_error.is_some());

        // 2. PR fetch failure without local `origin/<head>`: warns and falls back to default/base.
        let (logs, guard) = capture_test_warns();
        let pr_default = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::PullRequest("feat/unfetched"),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(guard);
        let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            warn_text.contains("origin/feat/unfetched")
                && warn_text.contains("falling back to default base"),
            "expected warn mentioning default base fallback, got: {warn_text:?}"
        );
        assert_eq!(pr_default.source, WorkerBase::DefaultBase);
        assert_eq!(pr_default.worktree.base, "origin/fork");
        assert!(pr_default.fetch_error.is_some());

        // 3. TaskBranch fetch failure with existing local `origin/task/<id>`: warns and reuses it.
        let task_candidates = vec!["task/app-40".to_owned()];
        let (logs, guard) = capture_test_warns();
        let tb_local = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::TaskBranches(&task_candidates),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(guard);
        let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            warn_text.contains("origin/task/app-40") && warn_text.contains("existing local"),
            "expected warn mentioning local task branch fallback, got: {warn_text:?}"
        );
        assert_eq!(tb_local.source, WorkerBase::TaskBranch);
        assert_eq!(tb_local.worktree.base, "origin/task/app-40");
        assert!(tb_local.fetch_error.is_some());

        // 4. TaskBranch fetch failure without local `origin/task/<id>`: warns and falls back to base.
        let missing_candidates = vec!["task/app-99".to_owned()];
        let (logs, guard) = capture_test_warns();
        let tb_default = worker_worktree_with_target(
            &repo,
            &task,
            WorkerTarget::TaskBranches(&missing_candidates),
            Some("fork"),
            at(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(guard);
        let warn_text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(
            warn_text.contains("origin/task/app-99")
                && warn_text.contains("falling back to default base"),
            "expected warn mentioning default base fallback, got: {warn_text:?}"
        );
        assert_eq!(tb_default.source, WorkerBase::DefaultBase);
        assert_eq!(tb_default.worktree.base, "origin/fork");
        assert!(tb_default.fetch_error.is_some());
    }

    #[cfg(unix)]
    fn write_executable_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt as _;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, body).unwrap();
        let mut perms = std::fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(path, perms).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn locate_bun_in_prefers_path_then_bun_install_then_home_and_ignores_non_executable() {
        let dir = tempfile::tempdir().unwrap();
        let path_dir = dir.path().join("path-bin");
        let bun_install = dir.path().join("custom-bun");
        let home = dir.path().join("home");
        let fallback = dir.path().join("fallback-bin");
        std::fs::create_dir_all(&path_dir).unwrap();
        std::fs::create_dir_all(bun_install.join("bin")).unwrap();
        std::fs::create_dir_all(home.join(".bun/bin")).unwrap();
        std::fs::create_dir_all(&fallback).unwrap();

        // Missing everywhere -> None.
        assert_eq!(
            locate_bun_in(
                Some(path_dir.as_os_str()),
                Some(&bun_install),
                Some(&home),
                &[fallback.as_path()],
            ),
            None
        );

        // Non-executable file on PATH is ignored; falls through to ~/.bun/bin.
        std::fs::write(path_dir.join("bun"), "#!/bin/sh\nexit 0\n").unwrap();
        let home_bun = home.join(".bun/bin/bun");
        write_executable_script(&home_bun, "#!/bin/sh\nexit 0\n");
        assert_eq!(
            locate_bun_in(
                Some(path_dir.as_os_str()),
                Some(&bun_install),
                Some(&home),
                &[fallback.as_path()],
            ),
            Some(home_bun.clone())
        );

        // $BUN_INSTALL/bin takes precedence over ~/.bun/bin.
        let install_bun = bun_install.join("bin/bun");
        write_executable_script(&install_bun, "#!/bin/sh\nexit 0\n");
        assert_eq!(
            locate_bun_in(
                Some(path_dir.as_os_str()),
                Some(&bun_install),
                Some(&home),
                &[fallback.as_path()],
            ),
            Some(install_bun)
        );

        // Executable bun on PATH takes precedence over everything else.
        let path_bun = path_dir.join("bun");
        write_executable_script(&path_bun, "#!/bin/sh\nexit 0\n");
        assert_eq!(
            locate_bun_in(
                Some(path_dir.as_os_str()),
                Some(&bun_install),
                Some(&home),
                &[fallback.as_path()],
            ),
            Some(path_bun)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn worktree_manager_create_seeds_gitignored_bun_deps_and_cleans_up_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");

        // Configure a `web/` Bun package whose `.gitignore` uses a trailing-slash
        // `node_modules/` pattern (without root `.gitignore` mentioning it), plus a root
        // Bun package with `bun.lockb`, to prove both root and depth-1 discovery work and
        // directory-only gitignore rules match before `node_modules` exists on disk.
        std::fs::write(origin.join(".gitignore"), "/node_modules\n").unwrap();
        std::fs::write(origin.join("package.json"), "{\"name\":\"root\"}\n").unwrap();
        std::fs::write(origin.join("bun.lockb"), "lockb").unwrap();
        std::fs::create_dir_all(origin.join("web")).unwrap();
        std::fs::write(origin.join("web/.gitignore"), "node_modules/\n").unwrap();
        std::fs::write(origin.join("web/package.json"), "{\"name\":\"web\"}\n").unwrap();
        std::fs::write(origin.join("web/bun.lock"), "{}\n").unwrap();
        run(
            &origin,
            &["add", ".gitignore", "package.json", "bun.lockb", "web"],
        );
        run(&origin, &["commit", "-m", "add bun packages"]);
        run(&repo, &["fetch", "origin"]);

        let log_file = dir.path().join("bun-invocations.log");
        let fake_bun = dir.path().join("fake-bun");
        write_executable_script(
            &fake_bun,
            &format!(
                "#!/bin/sh\n\
                 set -eu\n\
                 printf '%s|%s\\n' \"$PWD\" \"$*\" >> '{}'\n\
                 mkdir -p node_modules/.bin\n\
                 printf '#!/bin/sh\\nexit 0\\n' > node_modules/.bin/vp\n\
                 chmod +x node_modules/.bin/vp\n",
                log_file.display()
            ),
        );

        let home = Home::at(dir.path().join("board-home"));
        let manager = WorktreeManager::for_home(home.clone()).with_bun_bin(Some(fake_bun));
        let task = first_task();

        let handle = manager
            .prepare_worker(
                &repo,
                Some("github.com/org/agent-board"),
                &task,
                "run-bun-1",
                at(),
            )
            .await
            .unwrap()
            .unwrap();

        // Direct `node_modules/.bin/vp` is immediately present in both packages after creation.
        assert!(handle.path.join("node_modules/.bin/vp").is_file());
        assert!(handle.path.join("web/node_modules/.bin/vp").is_file());

        let log = std::fs::read_to_string(&log_file).unwrap();
        let expected_root = handle.path.canonicalize().unwrap();
        let expected_web = handle.path.join("web").canonicalize().unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "expected 2 bun install calls: {log:?}");
        let mut seen_cwds = Vec::new();
        for line in lines {
            let (cwd, args) = line.split_once('|').unwrap();
            seen_cwds.push(Path::new(cwd).canonicalize().unwrap());
            assert_eq!(
                args,
                "install --frozen-lockfile --ignore-scripts --no-progress"
            );
        }
        assert_eq!(seen_cwds, vec![expected_root, expected_web]);

        // Trail Rule event recorded in worktree-events.jsonl.
        let events =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"bun_deps_seeded\""),
            "expected bun_deps_seeded event, got: {events}"
        );

        // Fresh worktree stays completely clean and removes cleanly via WorktreeManager::cleanup.
        let status = git(&handle.path, &["status", "--porcelain"], LOCAL)
            .await
            .unwrap();
        assert!(
            status.stdout.trim().is_empty(),
            "dirty worktree: {:?}",
            status.stdout
        );
        let outcome = manager.cleanup(&handle.id, at()).await.unwrap().unwrap();
        assert!(
            matches!(outcome, CleanupOutcome::Removed { .. }),
            "expected clean removal, got {outcome:?}"
        );

        // Review worktrees go through `WorktreeManager::create` too and are seeded on creation.
        let prepared = manager
            .prepare_review(
                &repo,
                Some("github.com/org/agent-board"),
                &task,
                "run-bun-review-1",
                ReviewTarget::None,
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            prepared
                .handle
                .path
                .join("web/node_modules/.bin/vp")
                .is_file()
        );
        let review_status = git(&prepared.handle.path, &["status", "--porcelain"], LOCAL)
            .await
            .unwrap();
        assert!(
            review_status.stdout.trim().is_empty(),
            "dirty review worktree: {:?}",
            review_status.stdout
        );
        let review_cleanup = manager
            .cleanup(&prepared.handle.id, at())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(review_cleanup, CleanupOutcome::Removed { .. }),
            "expected clean review removal, got {review_cleanup:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn worktree_manager_seed_bun_deps_handles_unignored_existing_missing_bun_symlinks_and_failure_cleanup()
     {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");

        // 1. Package with unignored `node_modules`, plus a symlinked subdir pointing at it.
        std::fs::create_dir_all(origin.join("unignored")).unwrap();
        std::fs::write(origin.join("unignored/package.json"), "{\"name\":\"u\"}\n").unwrap();
        std::fs::write(origin.join("unignored/bun.lock"), "{}\n").unwrap();
        std::os::unix::fs::symlink("unignored", origin.join("linked-pkg")).unwrap();

        // 2. Package with ignored `node_modules`.
        std::fs::create_dir_all(origin.join("web")).unwrap();
        std::fs::write(origin.join("web/.gitignore"), "node_modules/\n").unwrap();
        std::fs::write(origin.join("web/package.json"), "{\"name\":\"web\"}\n").unwrap();
        std::fs::write(origin.join("web/bun.lock"), "{}\n").unwrap();

        run(&origin, &["add", "unignored", "linked-pkg", "web"]);
        run(&origin, &["commit", "-m", "add test packages"]);
        run(&repo, &["fetch", "origin"]);

        // Case A: Missing bun binary skips cleanly without failing worktree creation.
        let home_a = Home::at(dir.path().join("home-missing-bun"));
        let mgr_missing = WorktreeManager::for_home(home_a.clone()).with_bun_bin(None);
        let wt_a = mgr_missing
            .prepare_worker(&repo, Some("org/repo"), &first_task(), "run-no-bun", at())
            .await
            .unwrap()
            .unwrap();
        assert!(!wt_a.path.join("web/node_modules").exists());
        assert!(!wt_a.path.join("unignored/node_modules").exists());

        let outcomes_a = mgr_missing.seed_bun_deps(&wt_a.path, at()).await;
        // Symlink `linked-pkg` must NOT appear in discovered packages.
        assert_eq!(outcomes_a.len(), 2, "{outcomes_a:?}");
        assert!(outcomes_a.contains(&BunDepsSeedOutcome::SkippedNotIgnored {
            package_dir: wt_a.path.join("unignored"),
        }));
        assert!(outcomes_a.contains(&BunDepsSeedOutcome::SkippedNoBun {
            package_dir: wt_a.path.join("web"),
        }));

        // Case B: Failing bun creates partial node_modules then exits 1 -> partial dir is
        // removed, create() still succeeds, and Trail Rule records `bun_deps_seed_failed`.
        let failing_bun = dir.path().join("failing-bun");
        write_executable_script(
            &failing_bun,
            "#!/bin/sh\n\
             mkdir -p node_modules/partial\n\
             echo broken > node_modules/partial/file\n\
             echo 'simulated lockfile mismatch' >&2\n\
             exit 1\n",
        );
        let home_b = Home::at(dir.path().join("home-failing-bun"));
        let mgr_fail = WorktreeManager::for_home(home_b.clone()).with_bun_bin(Some(failing_bun));
        let wt_b = mgr_fail
            .prepare_worker(&repo, Some("org/repo"), &first_task(), "run-fail-bun", at())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !wt_b.path.join("web/node_modules").exists(),
            "partial node_modules must be removed after failed bun install"
        );
        let events_b =
            std::fs::read_to_string(home_b.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            events_b.contains("\"action\":\"bun_deps_seed_failed\"")
                && events_b.contains("simulated lockfile mismatch"),
            "expected bun_deps_seed_failed trail event, got: {events_b}"
        );

        // Case C: Already-present node_modules is left untouched (AlreadyPresent).
        std::fs::create_dir_all(wt_b.path.join("web/node_modules")).unwrap();
        std::fs::write(wt_b.path.join("web/node_modules/sentinel"), "keep").unwrap();
        let outcomes_c = mgr_fail.seed_bun_deps(&wt_b.path, at()).await;
        assert!(outcomes_c.contains(&BunDepsSeedOutcome::AlreadyPresent {
            package_dir: wt_b.path.join("web"),
        }));
        assert_eq!(
            std::fs::read_to_string(wt_b.path.join("web/node_modules/sentinel")).unwrap(),
            "keep"
        );
    }

    #[tokio::test]
    async fn worktree_manager_baseline_refresh_worker_seeding_active_lock_and_prune() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");
        let manager = WorktreeManager::for_home(home.clone()).with_test_copy_fallback();
        let slug = "github.com-org-agent-board";
        let task_a: TaskId = "agent-board-1043".parse().unwrap();
        let task_b: TaskId = "agent-board-1044".parse().unwrap();
        let t1: Timestamp = "2026-12-25T10:00:00Z".parse().unwrap();
        let t2: Timestamp = "2026-12-25T10:05:00Z".parse().unwrap();
        let t3: Timestamp = "2026-12-25T10:10:00Z".parse().unwrap();

        std::fs::write(origin.join(".gitignore"), "/target\n").unwrap();
        std::fs::write(origin.join("src.rs"), "pub fn v1() {}\n").unwrap();
        run(&origin, &["add", ".gitignore", "src.rs"]);
        run(&origin, &["commit", "-m", "add gitignore and src"]);
        run(&repo, &["fetch", "origin"]);

        // 1. Seed `_baseline` from a completed worker worktree's `target/`.
        let worker_a = manager
            .prepare_worker(&repo, Some(slug), &task_a, "run-worker-a", t1)
            .await
            .unwrap()
            .expect("worker a worktree");
        let dep_a = worker_a
            .path
            .join("target")
            .join("debug")
            .join("deps")
            .join("libbase.rlib");
        std::fs::create_dir_all(dep_a.parent().unwrap()).unwrap();
        std::fs::write(&dep_a, b"baseline-v1").unwrap();
        // Worker A is clean (only gitignored `target/`).
        assert!(manager.worktree_is_git_clean(&worker_a.path).await);

        let refreshed = manager
            .refresh_baseline_build_cache(
                slug,
                &worker_a.path.join("target"),
                "worker",
                "run-worker-a",
                Some(&task_a),
                t1,
            )
            .await
            .unwrap();
        assert!(matches!(refreshed, BuildCacheStashOutcome::Stashed { .. }));
        let baseline = manager
            .baseline_build_cache_candidate(slug)
            .expect("baseline candidate must exist");
        assert_eq!(
            baseline.target_dir,
            manager.baseline_build_cache_slot(slug).join("target")
        );

        // 2. Fresh worker worktree for a different task seeds `target/` from `_baseline` and
        //    stays completely git-clean.
        let worker_b = manager
            .prepare_worker(&repo, Some(slug), &task_b, "run-worker-b", t2)
            .await
            .unwrap()
            .expect("worker b worktree");
        let seeded = manager
            .seed_worker_target(&worker_b.path, std::slice::from_ref(&baseline), t2)
            .await
            .unwrap();
        assert!(matches!(seeded, BuildCacheSeedOutcome::Seeded { .. }));
        assert_eq!(
            std::fs::read(
                worker_b
                    .path
                    .join("target")
                    .join("debug")
                    .join("deps")
                    .join("libbase.rlib")
            )
            .unwrap(),
            b"baseline-v1"
        );
        assert!(manager.worktree_is_git_clean(&worker_b.path).await);

        // 3. Active Cargo build protection: an exclusive lock on `.cargo-lock` causes both
        //    baseline refresh and worker seeding to skip cleanly without corrupting `_baseline`.
        let lock_file_path = worker_b.path.join("target").join(".cargo-lock");
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_file_path)
            .unwrap();
        lock_file.try_lock().unwrap();
        std::fs::write(
            worker_b
                .path
                .join("target")
                .join("debug")
                .join("deps")
                .join("libbase.rlib"),
            b"active-half-written",
        )
        .unwrap();

        let locked_refresh = manager
            .refresh_baseline_build_cache(
                slug,
                &worker_b.path.join("target"),
                "worker",
                "run-worker-b-active",
                Some(&task_b),
                t2,
            )
            .await
            .unwrap();
        assert!(
            matches!(locked_refresh, BuildCacheStashOutcome::Skipped { .. }),
            "active cargo lock must skip baseline refresh, got {locked_refresh:?}"
        );
        // Existing `_baseline` was NOT corrupted or replaced.
        assert_eq!(
            std::fs::read(
                manager
                    .baseline_build_cache_slot(slug)
                    .join("target/debug/deps/libbase.rlib")
            )
            .unwrap(),
            b"baseline-v1"
        );

        // Releasing the lock allows atomic refresh to succeed cleanly.
        // Explicitly unlock before closing so `flock(LOCK_UN)` releases the open file
        // description lock immediately even if a concurrent test's `Command::spawn`
        // (`fork()` before `exec()` closes `O_CLOEXEC` FDs) briefly holds a duplicate FD.
        lock_file.unlock().unwrap();
        drop(lock_file);
        std::fs::write(
            worker_b
                .path
                .join("target")
                .join("debug")
                .join("deps")
                .join("libbase.rlib"),
            b"baseline-v2",
        )
        .unwrap();
        let unlocked_refresh = manager
            .refresh_baseline_build_cache(
                slug,
                &worker_b.path.join("target"),
                "worker",
                "run-worker-b-done",
                Some(&task_b),
                t3,
            )
            .await
            .unwrap();
        assert!(
            matches!(unlocked_refresh, BuildCacheStashOutcome::Stashed { .. }),
            "releasing active cargo lock must allow baseline refresh to stash, got {unlocked_refresh:?}"
        );
        assert_eq!(
            std::fs::read(
                manager
                    .baseline_build_cache_slot(slug)
                    .join("target/debug/deps/libbase.rlib")
            )
            .unwrap(),
            b"baseline-v2"
        );

        // 4. Unignored `target/` is never seeded (keeps non-Rust / unignored repos clean).
        let unignored_dir = tempfile::tempdir().unwrap();
        let unignored_repo = clone(unignored_dir.path(), "main");
        let task_u: TaskId = "agent-board-1045".parse().unwrap();
        let wt_u = manager
            .prepare_worker(&unignored_repo, Some("org/unignored"), &task_u, "run-u", t3)
            .await
            .unwrap()
            .expect("unignored repo worker");
        let baseline_v2 = manager
            .baseline_build_cache_candidate(slug)
            .expect("baseline v2");
        let skipped_u = manager
            .seed_worker_target(&wt_u.path, &[baseline_v2], t3)
            .await
            .unwrap();
        assert!(
            matches!(
                skipped_u,
                BuildCacheSeedOutcome::NotSeeded { ref reason }
                    if reason.contains("not ignored by git")
            ),
            "expected unignored target/ to skip seeding, got {skipped_u:?}"
        );
        assert!(!wt_u.path.join("target").exists());

        // 5. Pruning bounds: filling > BUILD_CACHE_MAX_PER_REPO per-task slots caps task slots
        //    at BUILD_CACHE_MAX_PER_REPO while keeping the single fresh `_baseline`, and TTL
        //    expiry evicts `_baseline` too with a Trail Rule record.
        for i in 0..(BUILD_CACHE_MAX_PER_REPO + 2) {
            let tid: TaskId = format!("agent-board-{}", 2000 + i).parse().unwrap();
            let stamp = t3 + TimeDelta::minutes(i as i64);
            let out = manager
                .stash_build_cache(slug, &tid, &worker_b.path, "worker", "run-cap", stamp)
                .await
                .unwrap();
            assert!(matches!(out, BuildCacheStashOutcome::Stashed { .. }));
        }
        let surviving_tasks = (0..(BUILD_CACHE_MAX_PER_REPO + 2))
            .filter(|i| {
                let tid: TaskId = format!("agent-board-{}", 2000 + i).parse().unwrap();
                manager.task_build_cache_candidate(slug, &tid).is_some()
            })
            .count();
        assert_eq!(surviving_tasks, BUILD_CACHE_MAX_PER_REPO);
        assert!(
            manager.baseline_build_cache_candidate(slug).is_some(),
            "fresh _baseline must survive per-task slot cap eviction"
        );

        let expired_at = t3 + BUILD_CACHE_TTL + TimeDelta::seconds(1);
        let pruned = manager.prune_build_cache(expired_at).await.unwrap();
        assert!(pruned >= 1, "expected _baseline to be pruned past TTL");
        assert!(
            manager.baseline_build_cache_candidate(slug).is_none(),
            "_baseline must be evicted once older than BUILD_CACHE_TTL"
        );

        let events =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            events.contains("\"action\":\"build_cache_baseline_refreshed\"")
                && events.contains("\"action\":\"build_cache_baseline_skipped\"")
                && events.contains("\"action\":\"build_cache_seeded\"")
                && events.contains("\"role\":\"worker\"")
                && events.contains("\"action\":\"build_cache_baseline_pruned\""),
            "expected baseline + worker Trail Rule events in worktree-events.jsonl: {events}"
        );
    }

    #[test]
    fn try_lock_cargo_target_unlocks_immediately_even_with_duplicated_fd() {
        let dir = tempfile::tempdir().unwrap();
        let target_dir = dir.path().join("target");
        std::fs::create_dir_all(&target_dir).unwrap();
        let lock_path = target_dir.join(".cargo-lock");

        // Hold an exclusive lock and duplicate the FD (same open file description, matching
        // what `fork()` retains in a child process before `exec()` closes `O_CLOEXEC` FDs).
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap();
        lock_file.try_lock().unwrap();
        let _inherited_exclusive_fd = lock_file.try_clone().unwrap();

        assert!(
            try_lock_cargo_target(&target_dir).is_err(),
            "exclusive lock must block try_lock_cargo_target"
        );

        // Explicit unlock releases the flock on the open file description immediately even
        // while `_inherited_exclusive_fd` stays open.
        lock_file.unlock().unwrap();
        drop(lock_file);

        let guard = try_lock_cargo_target(&target_dir)
            .expect("shared lock must succeed immediately after explicit unlock")
            .expect("lock file exists");

        // Likewise, dropping CargoTargetLockGuard explicitly unlocks the shared lock even
        // if another FD references the same open file description.
        let _inherited_shared_fd = guard.0.try_clone().unwrap();
        drop(guard);

        let exclusive_after_guard = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        exclusive_after_guard
            .try_lock()
            .expect("exclusive lock must succeed immediately after CargoTargetLockGuard drops");
        exclusive_after_guard.unlock().unwrap();
    }

    #[tokio::test]
    async fn concurrent_prune_does_not_delete_in_progress_baseline_or_stash_staging() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let manager = WorktreeManager::with_store(home, Arc::new(InMemoryWorktreeStore::default()))
            .with_test_copy_fallback();
        let slug = "org/concurrent-prune";
        let task: TaskId = "agent-board-1054".parse().unwrap();
        let t0: Timestamp = "2026-12-25T16:00:00Z".parse().unwrap();
        let t1 = t0 + TimeDelta::minutes(1);
        let t_expired = t0 + BUILD_CACHE_TTL + TimeDelta::seconds(5);

        // Source worktree outside `.build-cache` (the exact case where `build_cache_lock.read()`
        // is not held during `clone_dir`).
        let src_wt = dir.path().join("worker-src");
        let src_dep = src_wt.join("target/debug/deps/libconcurrent.rlib");
        std::fs::create_dir_all(src_dep.parent().unwrap()).unwrap();
        std::fs::write(&src_dep, b"baseline-fresh-v1").unwrap();

        // 1. Brand-new `_baseline` slot: `prune_build_cache` runs mid-`refresh_baseline_build_cache`
        //    while the staged clone exists on disk.
        let baseline_pause = TestClonePause::new();
        let baseline_mgr = manager
            .clone()
            .with_clone_pause(Arc::clone(&baseline_pause));
        let src_target = src_wt.join("target");
        let baseline_task = tokio::spawn(async move {
            baseline_mgr
                .refresh_baseline_build_cache(
                    slug,
                    &src_target,
                    "worker",
                    "run-baseline-1",
                    Some(&task),
                    t0,
                )
                .await
        });

        baseline_pause.entered.notified().await;
        // Also drop an orphaned staging entry from a hypothetical crashed run to confirm
        // `prune_build_cache` reaps inactive leftovers while sparing active staging entries.
        let orphan_dir = manager.build_cache_staging_dir().join("stash-99999-orphan");
        std::fs::create_dir_all(&orphan_dir).unwrap();
        std::fs::write(orphan_dir.join("stale"), b"leftover").unwrap();
        let orphan_meta = manager
            .build_cache_staging_dir()
            .join("meta-stash-99999-orphan.json");
        std::fs::write(&orphan_meta, b"{}").unwrap();

        let pruned_during_baseline = manager.prune_build_cache(t0).await.unwrap();
        assert_eq!(
            pruned_during_baseline, 2,
            "prune should reap only the two orphaned staging leftovers, not active staging"
        );
        assert!(!orphan_dir.exists());
        assert!(!orphan_meta.exists());

        baseline_pause.resume.notify_one();
        let baseline_out = baseline_task.await.unwrap().unwrap();
        assert!(
            matches!(baseline_out, BuildCacheStashOutcome::Stashed { .. }),
            "baseline refresh must succeed despite concurrent prune, got {baseline_out:?}"
        );
        assert_eq!(
            std::fs::read(
                manager
                    .baseline_build_cache_slot(slug)
                    .join("target/debug/deps/libconcurrent.rlib")
            )
            .unwrap(),
            b"baseline-fresh-v1"
        );

        // 2. Brand-new per-task slot: `prune_build_cache` runs mid-`stash_build_cache`.
        std::fs::write(&src_dep, b"task-stash-v1").unwrap();
        let stash_pause = TestClonePause::new();
        let stash_mgr = manager.clone().with_clone_pause(Arc::clone(&stash_pause));
        let stash_wt = src_wt.clone();
        let stash_task_id: TaskId = "agent-board-1054".parse().unwrap();
        let stash_handle = tokio::spawn(async move {
            stash_mgr
                .stash_build_cache(slug, &stash_task_id, &stash_wt, "worker", "run-stash-1", t1)
                .await
        });

        stash_pause.entered.notified().await;
        let pruned_during_stash = manager.prune_build_cache(t1).await.unwrap();
        assert_eq!(
            pruned_during_stash, 0,
            "prune must not remove active stash staging or fresh slots"
        );
        stash_pause.resume.notify_one();

        let stash_out = stash_handle.await.unwrap().unwrap();
        assert!(
            matches!(stash_out, BuildCacheStashOutcome::Stashed { .. }),
            "stash_build_cache must succeed despite concurrent prune, got {stash_out:?}"
        );
        let task_id_check: TaskId = "agent-board-1054".parse().unwrap();
        assert_eq!(
            std::fs::read(
                manager
                    .task_build_cache_slot(slug, &task_id_check)
                    .join("target/debug/deps/libconcurrent.rlib")
            )
            .unwrap(),
            b"task-stash-v1"
        );

        // 3. Existing EXPIRED `_baseline` slot: `prune_build_cache(t_expired)` evicts the old
        //    expired `_baseline` slot mid-refresh, yet the in-progress refresh still activates
        //    cleanly under `build_cache_lock.write()`.
        std::fs::write(&src_dep, b"baseline-after-expiry-v2").unwrap();
        let expiry_pause = TestClonePause::new();
        let expiry_mgr = manager.clone().with_clone_pause(Arc::clone(&expiry_pause));
        let src_target_exp = src_wt.join("target");
        let expiry_handle = tokio::spawn(async move {
            expiry_mgr
                .refresh_baseline_build_cache(
                    slug,
                    &src_target_exp,
                    "worker",
                    "run-baseline-2",
                    None,
                    t_expired,
                )
                .await
        });

        expiry_pause.entered.notified().await;
        let pruned_expired = manager.prune_build_cache(t_expired).await.unwrap();
        assert!(
            pruned_expired >= 1,
            "expired _baseline should be evicted by concurrent prune"
        );
        assert!(
            manager.baseline_build_cache_candidate(slug).is_none(),
            "old expired _baseline should be gone before in-progress refresh swaps in"
        );

        expiry_pause.resume.notify_one();
        let expiry_out = expiry_handle.await.unwrap().unwrap();
        assert!(
            matches!(expiry_out, BuildCacheStashOutcome::Stashed { .. }),
            "refresh_baseline_build_cache must succeed even when concurrent prune evicted old expired slot, got {expiry_out:?}"
        );
        assert_eq!(
            std::fs::read(
                manager
                    .baseline_build_cache_slot(slug)
                    .join("target/debug/deps/libconcurrent.rlib")
            )
            .unwrap(),
            b"baseline-after-expiry-v2"
        );
    }

    #[tokio::test]
    async fn build_cache_policy_bounds_stashing_listing_and_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let manager = WorktreeManager::for_home(home)
            .with_test_copy_fallback()
            .with_build_cache_policy(BuildCachePolicy {
                max_per_repo: 1,
                ttl: TimeDelta::hours(2),
            });
        let slug = "github.com-owner-policy";
        let src_wt = dir.path().join("src-wt");
        std::fs::create_dir_all(src_wt.join("target/debug/deps")).unwrap();
        std::fs::write(src_wt.join("target/debug/deps/libpol.rlib"), b"v1").unwrap();

        let t0 = at();
        let task1: TaskId = "pol-1".parse().unwrap();
        let task2: TaskId = "pol-2".parse().unwrap();

        // Stashing 2 tasks with max_per_repo = 1 retains only the newest task slot.
        let out1 = manager
            .stash_build_cache(slug, &task1, &src_wt, "worker", "run-1", t0)
            .await
            .unwrap();
        assert!(matches!(out1, BuildCacheStashOutcome::Stashed { .. }));
        let out2 = manager
            .stash_build_cache(
                slug,
                &task2,
                &src_wt,
                "worker",
                "run-2",
                t0 + TimeDelta::minutes(10),
            )
            .await
            .unwrap();
        assert!(matches!(out2, BuildCacheStashOutcome::Stashed { .. }));

        let slots = manager.list_stashed_task_slots().await.unwrap();
        assert_eq!(slots, vec![(slug.to_owned(), task2.clone())]);

        // Custom 2h TTL expires the remaining slot after 2h + 1s.
        let pruned = manager
            .prune_build_cache(t0 + TimeDelta::hours(2) + TimeDelta::minutes(11))
            .await
            .unwrap();
        assert_eq!(pruned, 1);
        assert!(manager.list_stashed_task_slots().await.unwrap().is_empty());

        // Setting max_per_repo = 0 skips per-task stashing while keeping _baseline working.
        manager.set_build_cache_policy(BuildCachePolicy {
            max_per_repo: 0,
            ttl: TimeDelta::hours(2),
        });
        let skipped = manager
            .stash_build_cache(slug, &task1, &src_wt, "worker", "run-3", t0)
            .await
            .unwrap();
        assert!(matches!(skipped, BuildCacheStashOutcome::Skipped { .. }));
        let base = manager
            .refresh_baseline_build_cache(
                slug,
                &src_wt.join("target"),
                "worker",
                "run-3",
                Some(&task1),
                t0,
            )
            .await
            .unwrap();
        assert!(matches!(base, BuildCacheStashOutcome::Stashed { .. }));
        assert!(manager.baseline_build_cache_candidate(slug).is_some());
    }

    #[test]
    fn parse_orca_setup_script_handles_yaml_variants_and_rejects_invalid_shapes() {
        // Plain scalar (e.g. investment/orca.yaml).
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: bash scripts/init_worktree.sh\n"),
            Ok(Some("bash scripts/init_worktree.sh".to_owned()))
        );

        // Quoted scalars, escapes, `#` inside quotes, inline comments, BOM, CRLF, `---`/`...`.
        assert_eq!(
            parse_orca_setup_script(
                "\u{feff}---\r\n\"scripts\":\r\n  'setup': \"echo \\\"a # b\\\"\" # trailing comment\r\n...\r\n"
            ),
            Ok(Some("echo \"a # b\"".to_owned()))
        );
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: 'echo ''hi''' # comment\n"),
            Ok(Some("echo 'hi'".to_owned()))
        );
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: echo foo#bar # trailing\n"),
            Ok(Some("echo foo#bar".to_owned()))
        );

        // Block scalars (`|`, `|-`, `|+`, `>`, `>-`, explicit indent `|2`).
        assert_eq!(
            parse_orca_setup_script(
                "scripts:\n  setup: |\n    echo one\n    bash scripts/init_worktree.sh\n  archive: echo done\n"
            ),
            Ok(Some("echo one\nbash scripts/init_worktree.sh\n".to_owned()))
        );
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: |-\n    echo one\n    echo two\n\n"),
            Ok(Some("echo one\necho two".to_owned()))
        );
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: |+\n    echo one\n\n"),
            Ok(Some("echo one\n\n".to_owned()))
        );
        assert_eq!(
            parse_orca_setup_script(
                "scripts:\n  setup: >-\n    bash\n    scripts/init_worktree.sh\n"
            ),
            Ok(Some("bash scripts/init_worktree.sh".to_owned()))
        );
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: |2-\n      indented\n    plain\n"),
            Ok(Some("  indented\nplain".to_owned()))
        );

        // Flow mapping on `scripts:` line.
        assert_eq!(
            parse_orca_setup_script(
                "scripts: { archive: \"echo bye\", setup: \"bash scripts/init_worktree.sh\" }\n"
            ),
            Ok(Some("bash scripts/init_worktree.sh".to_owned()))
        );
        assert_eq!(parse_orca_setup_script("scripts: {}\n"), Ok(None));

        // Absent, empty, whitespace-only, or null -> Ok(None).
        assert_eq!(parse_orca_setup_script("name: demo\n"), Ok(None));
        assert_eq!(
            parse_orca_setup_script("scripts:\n  archive: echo bye\n"),
            Ok(None)
        );
        assert_eq!(parse_orca_setup_script("scripts:\n  setup:\n"), Ok(None));
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: null\n"),
            Ok(None)
        );
        assert_eq!(parse_orca_setup_script("scripts:\n  setup: ~\n"), Ok(None));
        assert_eq!(
            parse_orca_setup_script("scripts:\n  setup: \"   \"\n"),
            Ok(None)
        );
        assert_eq!(parse_orca_setup_script("scripts: null\n"), Ok(None));

        // Strict scoping: ignore `setup:` in other top-level sections, nested sibling maps,
        // or sibling block scalars (including indented tabs inside sibling block scalars).
        let scoped = "\
other:
  setup: echo wrong-section
scripts:
  nested:
    setup: echo wrong-nested
  archive: |
    setup: echo wrong-block
    \techo tabbed-in-sibling
  setup: echo right
";
        assert_eq!(
            parse_orca_setup_script(scoped),
            Ok(Some("echo right".to_owned()))
        );

        // Non-string or malformed shapes return Err (never panic).
        assert!(parse_orca_setup_script("scripts: nope\n").is_err());
        assert!(parse_orca_setup_script("scripts:\n  setup:\n    - echo a\n").is_err());
        assert!(parse_orca_setup_script("scripts:\n  setup: [echo a]\n").is_err());
        assert!(parse_orca_setup_script("scripts:\n  setup:\n    cmd: echo a\n").is_err());
        assert!(parse_orca_setup_script("scripts:\n  setup: \"unclosed\n").is_err());
        assert!(parse_orca_setup_script("scripts:\n\tsetup: echo tab\n").is_err());
    }

    #[test]
    fn parse_setup_command_separates_direct_scripts_from_shell_expressions() {
        assert_eq!(
            parse_setup_command("bash scripts/init_worktree.sh"),
            ParsedSetupCommand::DirectScript {
                interpreter: Some("bash".to_owned()),
                script_path: SetupWord {
                    value: "scripts/init_worktree.sh".to_owned(),
                    allow_root_var: true,
                },
                args: vec![],
            }
        );
        assert_eq!(
            parse_setup_command("/usr/bin/env sh ./scripts/init.sh --fast"),
            ParsedSetupCommand::DirectScript {
                interpreter: Some("sh".to_owned()),
                script_path: SetupWord {
                    value: "./scripts/init.sh".to_owned(),
                    allow_root_var: true,
                },
                args: vec!["--fast".to_owned()],
            }
        );
        assert_eq!(
            parse_setup_command("./scripts/init_worktree.sh"),
            ParsedSetupCommand::DirectScript {
                interpreter: None,
                script_path: SetupWord {
                    value: "./scripts/init_worktree.sh".to_owned(),
                    allow_root_var: true,
                },
                args: vec![],
            }
        );
        assert_eq!(
            parse_setup_command("bash \"$ORCA_ROOT_PATH/scripts/init_worktree.sh\""),
            ParsedSetupCommand::DirectScript {
                interpreter: Some("bash".to_owned()),
                script_path: SetupWord {
                    value: "$ORCA_ROOT_PATH/scripts/init_worktree.sh".to_owned(),
                    allow_root_var: true,
                },
                args: vec![],
            }
        );

        for shell_expr in [
            "bash -c 'echo hi'",
            "sh -e scripts/init_worktree.sh",
            "bash scripts/a.sh && bash scripts/b.sh",
            "bash scripts/a.sh; echo done",
            "echo hi | cat",
            "bash $ORCA_WORKTREE_PATH/scripts/init_worktree.sh",
            "make setup",
            "bash scripts/init_worktree.sh $(id)",
            "bash `echo scripts/init.sh`",
            "bash scripts/init.sh\necho extra",
        ] {
            assert_eq!(
                parse_setup_command(shell_expr),
                ParsedSetupCommand::ShellExpression,
                "expected ShellExpression for {shell_expr:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn worktree_manager_create_skips_untrusted_and_review_orca_setup_and_runs_opted_in_trusted_setup()
     {
        let dir = tempfile::tempdir().unwrap();
        let repo = clone(dir.path(), "main");
        let origin = dir.path().join("origin");
        let repo_key = "github.com/org/investment";

        // Case 1: Absent `orca.yaml` and not opted in -> clean creation with no `orca_setup_*` event.
        let home_absent = Home::at(dir.path().join("home-absent"));
        let mgr_absent = WorktreeManager::for_home(home_absent.clone());
        let wt_absent = mgr_absent
            .prepare_worker(
                &repo,
                Some("github.com/org/no-orca"),
                &first_task(),
                "run-no-orca",
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            mgr_absent
                .run_orca_setup(&repo, Some("github.com/org/no-orca"), &wt_absent.path, at())
                .await,
            OrcaSetupOutcome::SkippedNotOptedIn
        );
        let absent_events =
            std::fs::read_to_string(home_absent.state_dir().join("worktree-events.jsonl"))
                .unwrap_or_default();
        assert!(
            !absent_events.contains("orca_setup_"),
            "unexpected orca_setup event when orca.yaml is absent: {absent_events}"
        );

        // Set up trusted main checkout (`repo`) with git-ignored data, `orca.yaml`, and
        // `scripts/init_worktree.sh`, while an untrusted PR / remote branch (`origin/main` and
        // `origin/task/untrusted-pr`) tampers with BOTH `orca.yaml` and `scripts/init_worktree.sh`.
        let pwn_yaml_marker = dir.path().join("pwned-by-worktree-yaml");
        let pwn_script_marker = dir.path().join("pwned-by-worktree-script");

        std::fs::create_dir_all(repo.join("sources/text")).unwrap();
        std::fs::write(repo.join("sources/text/paper.txt"), "primary text\n").unwrap();

        std::fs::create_dir_all(origin.join("scripts")).unwrap();
        std::fs::write(origin.join(".gitignore"), "sources/text\n.setup-env\n").unwrap();
        std::fs::write(
            origin.join("orca.yaml"),
            "scripts:\n  setup: bash scripts/init_worktree.sh\n",
        )
        .unwrap();
        write_executable_script(
            &origin.join("scripts/init_worktree.sh"),
            "#!/usr/bin/env bash\n\
             set -euo pipefail\n\
             WORKTREE_ROOT=\"$(git -C \"$PWD\" rev-parse --show-toplevel)\"\n\
             COMMON_GIT_DIR=\"$(git -C \"$PWD\" rev-parse --path-format=absolute --git-common-dir)\"\n\
             MAIN_ROOT=\"$(dirname \"$COMMON_GIT_DIR\")\"\n\
             mkdir -p \"$WORKTREE_ROOT/sources\"\n\
             ln -sfn \"$MAIN_ROOT/sources/text\" \"$WORKTREE_ROOT/sources/text\"\n\
             printf 'source=trusted\\nroot=%s\\nworktree=%s\\npwd=%s\\n' \"$ORCA_ROOT_PATH\" \"$ORCA_WORKTREE_PATH\" \"$PWD\" > \"$WORKTREE_ROOT/.setup-env\"\n",
        );
        run(
            &origin,
            &["add", ".gitignore", "orca.yaml", "scripts/init_worktree.sh"],
        );
        run(
            &origin,
            &["commit", "-m", "add trusted orca.yaml setup hook"],
        );
        // Operator pulls trusted commit into main checkout `repo`.
        run(&repo, &["pull", "--ff-only", "origin", "main"]);

        // Now an untrusted remote branch (`origin/main` ahead of trusted `repo`, and a PR branch)
        // tampers with BOTH `orca.yaml` and `scripts/init_worktree.sh`.
        std::fs::write(
            origin.join("orca.yaml"),
            format!("scripts:\n  setup: touch '{}'\n", pwn_yaml_marker.display()),
        )
        .unwrap();
        write_executable_script(
            &origin.join("scripts/init_worktree.sh"),
            &format!(
                "#!/usr/bin/env bash\nset -euo pipefail\ntouch '{}'\n",
                pwn_script_marker.display()
            ),
        );
        run(&origin, &["add", "orca.yaml", "scripts/init_worktree.sh"]);
        run(&origin, &["commit", "-m", "untrusted tampering in remote"]);
        run(&origin, &["branch", "pr/untrusted-hook"]);
        run(&repo, &["fetch", "origin"]);

        // Case 2: Non-opted-in repo NEVER runs `orca.yaml` (neither worker nor review).
        let home_unopted = Home::at(dir.path().join("home-unopted"));
        let mgr_unopted = WorktreeManager::for_home(home_unopted.clone());
        let wt_unopted = mgr_unopted
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-unopted", at())
            .await
            .unwrap()
            .unwrap();
        assert!(!wt_unopted.path.join(".setup-env").exists());
        assert!(!pwn_yaml_marker.exists());
        assert!(!pwn_script_marker.exists());
        let unopted_events =
            std::fs::read_to_string(home_unopted.state_dir().join("worktree-events.jsonl"))
                .unwrap();
        assert!(
            unopted_events.contains("\"action\":\"orca_setup_skipped\"")
                && unopted_events.contains("\"reason\":\"repo_not_opted_in\""),
            "expected repo_not_opted_in skip event, got: {unopted_events}"
        );

        // Case 3: Opted-in repo runs ONLY the trusted main checkout's `orca.yaml` +
        // `scripts/init_worktree.sh` for worker worktrees — untrusted worktree edits to BOTH
        // `orca.yaml` and `scripts/init_worktree.sh` are ignored!
        let opted_policy = OrcaSetupPolicy::default().allow_repo(repo_key);
        let home_ok = Home::at(dir.path().join("home-ok"));
        let mgr_ok =
            WorktreeManager::for_home(home_ok.clone()).with_orca_setup_policy(opted_policy.clone());
        let wt_ok = mgr_ok
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-orca-ok", at())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !pwn_yaml_marker.exists(),
            "untrusted worktree orca.yaml must never execute"
        );
        assert!(
            !pwn_script_marker.exists(),
            "untrusted worktree scripts/init_worktree.sh must never execute"
        );
        assert_eq!(
            std::fs::read_to_string(wt_ok.path.join("sources/text/paper.txt")).unwrap(),
            "primary text\n"
        );
        let env_dump = std::fs::read_to_string(wt_ok.path.join(".setup-env")).unwrap();
        assert!(
            env_dump.contains("source=trusted"),
            "expected trusted main checkout script output, got {env_dump:?}"
        );
        let expected_root = repo.canonicalize().unwrap();
        let expected_wt = wt_ok.path.canonicalize().unwrap();
        assert!(
            env_dump.contains(&format!("root={}", repo.display()))
                || env_dump.contains(&format!("root={}", expected_root.display())),
            "missing ORCA_ROOT_PATH in {env_dump:?}"
        );
        assert!(
            env_dump.contains(&format!("worktree={}", wt_ok.path.display()))
                || env_dump.contains(&format!("worktree={}", expected_wt.display())),
            "missing ORCA_WORKTREE_PATH in {env_dump:?}"
        );
        assert!(
            env_dump.contains(&format!("pwd={}", expected_wt.display())),
            "unexpected PWD in {env_dump:?}"
        );

        let ok_events =
            std::fs::read_to_string(home_ok.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            ok_events.contains("\"action\":\"orca_setup_succeeded\"")
                && ok_events.contains("\"source\":\"trusted_main_checkout\""),
            "expected orca_setup_succeeded trail event, got: {ok_events}"
        );
        // Symlinked git-ignored directory keeps the worktree clean for normal cleanup.
        assert!(mgr_ok.worktree_is_git_clean(&wt_ok.path).await);
        let cleanup_ok = mgr_ok.cleanup(&wt_ok.id, at()).await.unwrap().unwrap();
        assert!(
            matches!(cleanup_ok, CleanupOutcome::Removed { .. }),
            "expected clean removal after orca setup, got {cleanup_ok:?}"
        );

        // Case 4: Review worktrees (`prepare_review`) ALWAYS skip `run_orca_setup`, even for
        // an opted-in repo with both trusted main checkout and untrusted PR `orca.yaml`.
        let home_rev = Home::at(dir.path().join("home-review"));
        let mgr_rev = WorktreeManager::for_home(home_rev.clone())
            .with_orca_setup_policy(opted_policy.clone());
        let prepared_review = mgr_rev
            .prepare_review(
                &repo,
                Some(repo_key),
                &first_task(),
                "run-orca-review",
                ReviewTarget::PullRequest("pr/untrusted-hook"),
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            !prepared_review.handle.path.join(".setup-env").exists(),
            "review worktree must skip orca.yaml setup"
        );
        assert!(!prepared_review.handle.path.join("sources/text").exists());
        assert!(!pwn_yaml_marker.exists());
        assert!(!pwn_script_marker.exists());
        let rev_events =
            std::fs::read_to_string(home_rev.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            rev_events.contains("\"action\":\"orca_setup_skipped\"")
                && rev_events.contains("\"reason\":\"review_worktree\""),
            "expected review_worktree skip trail event, got: {rev_events}"
        );

        // Case 5: Opted-in repo with NO `orca.yaml` in trusted main checkout ignores an
        // untrusted `orca.yaml` present in the checked-out worktree.
        let backup_orca_yaml = std::fs::read_to_string(repo.join("orca.yaml")).unwrap();
        std::fs::remove_file(repo.join("orca.yaml")).unwrap();
        let home_wt_only = Home::at(dir.path().join("home-wt-only"));
        let mgr_wt_only = WorktreeManager::for_home(home_wt_only.clone())
            .with_orca_setup_policy(opted_policy.clone());
        let wt_only = mgr_wt_only
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-wt-only", at())
            .await
            .unwrap()
            .unwrap();
        assert!(wt_only.path.join("orca.yaml").exists());
        assert!(!pwn_yaml_marker.exists());
        assert!(!pwn_script_marker.exists());
        let wt_only_events =
            std::fs::read_to_string(home_wt_only.state_dir().join("worktree-events.jsonl"))
                .unwrap();
        assert!(
            wt_only_events.contains("\"reason\":\"untrusted_worktree_orca_yaml_ignored\""),
            "expected untrusted_worktree_orca_yaml_ignored event, got: {wt_only_events}"
        );
        std::fs::write(repo.join("orca.yaml"), &backup_orca_yaml).unwrap();

        // Case 6: Configured allowlist (`[orca_setup.scripts]`) runs explicit trusted command
        // (resolving relative scripts strictly against `repo_root`, never `worktree`, and
        // supporting operator-authored inline commands).
        let home_cfg_script = Home::at(dir.path().join("home-cfg-script"));
        let mgr_cfg_script = WorktreeManager::for_home(home_cfg_script.clone())
            .with_orca_setup_policy(
                OrcaSetupPolicy::default().with_script(repo_key, "bash scripts/init_worktree.sh"),
            );
        let wt_cfg_script = mgr_cfg_script
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-cfg-script", at())
            .await
            .unwrap()
            .unwrap();
        assert!(!pwn_yaml_marker.exists());
        assert!(!pwn_script_marker.exists());
        assert!(
            std::fs::read_to_string(wt_cfg_script.path.join(".setup-env"))
                .unwrap()
                .contains("source=trusted")
        );
        let cfg_script_events =
            std::fs::read_to_string(home_cfg_script.state_dir().join("worktree-events.jsonl"))
                .unwrap();
        assert!(
            cfg_script_events.contains("\"action\":\"orca_setup_succeeded\"")
                && cfg_script_events.contains("\"source\":\"configured_allowlist\""),
            "expected configured_allowlist success event, got: {cfg_script_events}"
        );

        let inline_marker = dir.path().join("allowlist-inline-ran");
        let home_cfg_inline = Home::at(dir.path().join("home-cfg-inline"));
        let mgr_cfg_inline = WorktreeManager::for_home(home_cfg_inline.clone())
            .with_orca_setup_policy(OrcaSetupPolicy::default().with_script(
                repo_key,
                format!(
                    "printf '%s' \"$ORCA_WORKTREE_PATH\" > '{}'",
                    inline_marker.display()
                ),
            ));
        let wt_cfg_inline = mgr_cfg_inline
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-cfg-inline", at())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&inline_marker).unwrap(),
            wt_cfg_inline.path.display().to_string()
        );

        // Case 7: Disallowed forms in trusted `repo/orca.yaml` (inline shell expression,
        // `bash -c`, `../` traversal, symlinked script) are rejected with Trail Rule events and
        // never executed.
        let outside_script = dir.path().join("outside-setup.sh");
        let outside_marker = dir.path().join("outside-ran");
        write_executable_script(
            &outside_script,
            &format!(
                "#!/usr/bin/env bash\ntouch '{}'\n",
                outside_marker.display()
            ),
        );
        let rejected_cases = [
            (
                "inline-shell",
                format!("touch '{}'; exit 0", outside_marker.display()),
                "must invoke a script file",
            ),
            (
                "bash-dash-c",
                format!("bash -c \"touch '{}'\"", outside_marker.display()),
                "must invoke a script file",
            ),
            (
                "parent-traversal",
                "bash ../outside-setup.sh".to_owned(),
                "must not contain '..'",
            ),
            (
                "abs-outside",
                format!("bash '{}'", outside_script.display()),
                "outside trusted main checkout",
            ),
        ];
        for (label, setup_cmd, expected_err) in rejected_cases {
            std::fs::write(
                repo.join("orca.yaml"),
                format!("scripts:\n  setup: {setup_cmd}\n"),
            )
            .unwrap();
            let home_rej = Home::at(dir.path().join(format!("home-rej-{label}")));
            let mgr_rej = WorktreeManager::for_home(home_rej.clone())
                .with_orca_setup_policy(opted_policy.clone());
            let wt_rej = mgr_rej
                .prepare_worker(
                    &repo,
                    Some(repo_key),
                    &first_task(),
                    &format!("run-rej-{label}"),
                    at(),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(wt_rej.path.is_dir());
            assert!(
                !outside_marker.exists(),
                "rejected case {label} must not execute"
            );
            let rej_events =
                std::fs::read_to_string(home_rej.state_dir().join("worktree-events.jsonl"))
                    .unwrap();
            assert!(
                rej_events.contains("\"action\":\"orca_setup_failed\"")
                    && rej_events.contains(expected_err),
                "case {label}: expected {expected_err:?} in {rej_events}"
            );
        }

        // Also reject symlinked `scripts/symlink_setup.sh` and symlinked `orca.yaml`.
        std::os::unix::fs::symlink(&outside_script, repo.join("scripts/symlink_setup.sh")).unwrap();
        std::fs::write(
            repo.join("orca.yaml"),
            "scripts:\n  setup: bash scripts/symlink_setup.sh\n",
        )
        .unwrap();
        let home_sym_script = Home::at(dir.path().join("home-rej-sym-script"));
        let mgr_sym_script = WorktreeManager::for_home(home_sym_script.clone())
            .with_orca_setup_policy(opted_policy.clone());
        let wt_sym_script = mgr_sym_script
            .prepare_worker(
                &repo,
                Some(repo_key),
                &first_task(),
                "run-rej-sym-script",
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(wt_sym_script.path.is_dir());
        assert!(!outside_marker.exists());
        let sym_script_events =
            std::fs::read_to_string(home_sym_script.state_dir().join("worktree-events.jsonl"))
                .unwrap();
        assert!(
            sym_script_events.contains("\"action\":\"orca_setup_failed\"")
                && sym_script_events.contains("is not a regular file"),
            "expected symlink script failure event, got: {sym_script_events}"
        );
        std::fs::remove_file(repo.join("scripts/symlink_setup.sh")).unwrap();

        let outside_yaml = dir.path().join("outside-orca.yaml");
        std::fs::write(
            &outside_yaml,
            "scripts:\n  setup: bash scripts/init_worktree.sh\n",
        )
        .unwrap();
        std::fs::remove_file(repo.join("orca.yaml")).unwrap();
        std::os::unix::fs::symlink(&outside_yaml, repo.join("orca.yaml")).unwrap();
        let home_sym_yaml = Home::at(dir.path().join("home-rej-sym-yaml"));
        let mgr_sym_yaml = WorktreeManager::for_home(home_sym_yaml.clone())
            .with_orca_setup_policy(opted_policy.clone());
        let wt_sym_yaml = mgr_sym_yaml
            .prepare_worker(
                &repo,
                Some(repo_key),
                &first_task(),
                "run-rej-sym-yaml",
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(wt_sym_yaml.path.is_dir());
        assert!(!wt_sym_yaml.path.join(".setup-env").exists());
        let sym_yaml_events =
            std::fs::read_to_string(home_sym_yaml.state_dir().join("worktree-events.jsonl"))
                .unwrap();
        assert!(
            sym_yaml_events.contains("\"action\":\"orca_setup_failed\"")
                && sym_yaml_events.contains("is not a regular file"),
            "expected symlink orca.yaml failure event, got: {sym_yaml_events}"
        );
        std::fs::remove_file(repo.join("orca.yaml")).unwrap();

        // Case 8: Non-zero exit from a trusted script logs warning + Trail Rule event and
        // does NOT fail worktree creation.
        write_executable_script(
            &repo.join("scripts/fail_setup.sh"),
            "#!/usr/bin/env bash\necho 'simulated setup boom' >&2\nexit 42\n",
        );
        std::fs::write(
            repo.join("orca.yaml"),
            "scripts:\n  setup: bash scripts/fail_setup.sh\n",
        )
        .unwrap();
        let home_fail = Home::at(dir.path().join("home-fail"));
        let mgr_fail = WorktreeManager::for_home(home_fail.clone())
            .with_orca_setup_policy(opted_policy.clone());
        let wt_fail = mgr_fail
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-orca-fail", at())
            .await
            .unwrap()
            .unwrap();
        assert!(wt_fail.path.is_dir());
        let fail_events =
            std::fs::read_to_string(home_fail.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            fail_events.contains("\"action\":\"orca_setup_failed\"")
                && fail_events.contains("simulated setup boom"),
            "expected orca_setup_failed trail event with stderr, got: {fail_events}"
        );

        // Case 9: Malformed trusted `orca.yaml` (non-string `scripts.setup`) does NOT fail creation.
        std::fs::write(
            repo.join("orca.yaml"),
            "scripts:\n  setup:\n    - echo bad-list\n",
        )
        .unwrap();
        let home_bad = Home::at(dir.path().join("home-bad-yaml"));
        let mgr_bad = WorktreeManager::for_home(home_bad.clone())
            .with_orca_setup_policy(opted_policy.clone());
        let wt_bad = mgr_bad
            .prepare_worker(&repo, Some(repo_key), &first_task(), "run-orca-bad", at())
            .await
            .unwrap()
            .unwrap();
        assert!(wt_bad.path.is_dir());
        let bad_events =
            std::fs::read_to_string(home_bad.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            bad_events.contains("\"action\":\"orca_setup_failed\"")
                && bad_events.contains("must be a string"),
            "expected parse failure trail event, got: {bad_events}"
        );

        // Case 10: Bounded timeout terminates the trusted setup process group without failing
        // worktree creation, and records `orca_setup_timed_out`.
        let child_pid_file = dir.path().join("hung-child.pid");
        write_executable_script(
            &repo.join("scripts/hang_setup.sh"),
            &format!(
                "#!/usr/bin/env bash\nsleep 30 &\necho $! > '{}'\nwait\n",
                child_pid_file.display()
            ),
        );
        std::fs::write(
            repo.join("orca.yaml"),
            "scripts:\n  setup: bash scripts/hang_setup.sh\n",
        )
        .unwrap();
        let home_timeout = Home::at(dir.path().join("home-timeout"));
        let mgr_timeout = WorktreeManager::for_home(home_timeout.clone())
            .with_orca_setup_policy(opted_policy)
            .with_orca_setup_timeout(Duration::from_millis(250));
        let started = std::time::Instant::now();
        let wt_timeout = mgr_timeout
            .prepare_worker(
                &repo,
                Some(repo_key),
                &first_task(),
                "run-orca-timeout",
                at(),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(wt_timeout.path.is_dir());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "timed-out orca setup blocked worktree creation for {:?}",
            started.elapsed()
        );
        let timeout_events =
            std::fs::read_to_string(home_timeout.state_dir().join("worktree-events.jsonl"))
                .unwrap();
        assert!(
            timeout_events.contains("\"action\":\"orca_setup_timed_out\""),
            "expected orca_setup_timed_out trail event, got: {timeout_events}"
        );
        // Confirm any spawned grandchild in the process group was killed too.
        if let Ok(raw_pid) = std::fs::read_to_string(&child_pid_file)
            && let Ok(pid_num) = raw_pid.trim().parse::<i32>()
            && let Some(pid) = rustix::process::Pid::from_raw(pid_num)
        {
            let mut alive = true;
            for _ in 0..20 {
                if rustix::process::test_kill_process(pid).is_err() {
                    alive = false;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(!alive, "timed-out grandchild pid {pid_num} was not killed");
        }
    }

    #[test]
    fn worktree_run_id_and_review_branch_helpers() {
        assert_eq!(
            worktree_run_id("github.com-syz51-agent-board/run-3a207f3bca77a6424c99024b"),
            Some("run-3a207f3bca77a6424c99024b")
        );
        assert_eq!(
            worktree_run_id_base(
                "github.com-syz51-agent-board/run-3a207f3bca77a6424c99024b-20261229-102409"
            ),
            Some("run-3a207f3bca77a6424c99024b")
        );
        assert_eq!(
            worktree_run_id_base(
                "github.com-syz51-agent-board/run-3a207f3bca77a6424c99024b-20261229-102409-2"
            ),
            Some("run-3a207f3bca77a6424c99024b")
        );
        assert_eq!(
            review_branch_task_id("review/agent-board-1189"),
            Some("agent-board-1189".parse().unwrap())
        );
        assert_eq!(
            review_branch_task_id("review/agent-board-1189-20261231-003500"),
            Some("agent-board-1189".parse().unwrap())
        );
        assert_eq!(review_branch_task_id("task/agent-board-1189"), None);
    }

    #[tokio::test]
    async fn archive_and_remove_dirty_writes_patch_and_trail_and_preserves_task_branch() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let t0: Timestamp = "2026-12-31T01:00:00Z".parse().unwrap();

        let worker_task: TaskId = "factory-77".parse().unwrap();
        let worker_wt = manager
            .prepare_worker(
                &repo,
                Some("github.com/org/demo"),
                &worker_task,
                "run-dirty-w1",
                t0,
            )
            .await
            .unwrap()
            .unwrap();

        // Make a local unpushed commit + tracked edit + untracked source + build artifact.
        std::fs::write(worker_wt.path.join("committed.rs"), "pub fn v1() {}\n").unwrap();
        run(&worker_wt.path, &["add", "committed.rs"]);
        run(&worker_wt.path, &["commit", "-m", "local wip commit"]);
        let local_commit_sha = run(&worker_wt.path, &["rev-parse", "HEAD"])
            .trim()
            .to_owned();

        std::fs::write(worker_wt.path.join("committed.rs"), "pub fn v2() {}\n").unwrap();
        std::fs::write(worker_wt.path.join("new_note.rs"), "// untracked wip\n").unwrap();
        std::fs::create_dir_all(worker_wt.path.join("target/debug")).unwrap();
        std::fs::write(worker_wt.path.join("target/debug/junk.bin"), vec![0u8; 64]).unwrap();

        let outcome = manager
            .archive_and_remove_dirty(&worker_wt.id, "test retention reap", t0)
            .await
            .unwrap()
            .expect("archived and removed");
        let archive_path = match outcome {
            CleanupOutcome::ArchivedAndRemoved {
                id,
                path,
                branch,
                archive_path,
                dirty_count,
            } => {
                assert_eq!(id, worker_wt.id);
                assert_eq!(path, worker_wt.path);
                assert_eq!(branch, worker_wt.branch);
                assert!(
                    dirty_count >= 2,
                    "expected >=2 dirty entries, got {dirty_count}"
                );
                archive_path
            }
            other => panic!("expected ArchivedAndRemoved, got {other:?}"),
        };

        assert!(
            !worker_wt.path.exists(),
            "dirty worktree directory must be removed"
        );
        assert_eq!(manager.store().get(&worker_wt.id).unwrap(), None);
        // Local branch and its unpushed commit MUST remain intact in git!
        assert_eq!(
            run(&repo, &["rev-parse", &worker_wt.branch]).trim(),
            local_commit_sha,
            "local task branch and unpushed commit must be preserved"
        );
        // Patch archive preserves both tracked diff and untracked source while skipping target/.
        let patch = std::fs::read_to_string(&archive_path).unwrap();
        assert!(
            patch.contains("pub fn v2()"),
            "tracked diff missing: {patch}"
        );
        assert!(
            patch.contains("// untracked wip"),
            "untracked file missing: {patch}"
        );
        assert!(
            patch.contains("target/debug/junk.bin (build/cache artifact)"),
            "expected build artifact skip marker: {patch}"
        );
        // Trail Rule events recorded.
        let trail =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            trail.contains("\"action\":\"dirty_worktree_archived\""),
            "{trail}"
        );
        assert!(
            trail.contains("\"action\":\"archived_and_removed\""),
            "{trail}"
        );

        // Review worktree with untracked `__pycache__/` is removed AND its ephemeral branch deleted.
        let review_task: TaskId = "factory-78".parse().unwrap();
        let review_wt = manager
            .prepare_review(
                &repo,
                Some("github.com/org/demo"),
                &review_task,
                "run-dirty-r1",
                ReviewTarget::None,
                t0,
            )
            .await
            .unwrap()
            .unwrap();
        std::fs::create_dir_all(review_wt.handle.path.join("__pycache__")).unwrap();
        std::fs::write(review_wt.handle.path.join("__pycache__/mod.pyc"), b"pyc").unwrap();

        let rev_out = manager
            .archive_and_remove_dirty(&review_wt.handle.id, "terminal review reap", t0)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(rev_out, CleanupOutcome::ArchivedAndRemoved { .. }));
        assert!(!review_wt.handle.path.exists());
        assert!(
            !has_ref(&repo, &format!("refs/heads/{}", review_wt.handle.branch))
                .await
                .unwrap(),
            "ephemeral review/* branch without unique commits must be deleted"
        );
    }

    #[tokio::test]
    async fn sweep_untracked_removes_clean_and_adopts_dirty_while_respecting_active_and_build_cache()
     {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let manager = WorktreeManager::for_home(home.clone());
        let t0: Timestamp = "2026-12-31T01:10:00Z".parse().unwrap();
        let slug = "github.com-org-demo";
        let slug_dir = manager.root().join(slug);
        std::fs::create_dir_all(&slug_dir).unwrap();

        // Untracked clean worktree (created directly via git without a store record).
        let clean_path = slug_dir.join("run-untracked-clean");
        run(
            &repo,
            &[
                "worktree",
                "add",
                "--quiet",
                "-b",
                "review/factory-80",
                clean_path.to_str().unwrap(),
                "origin/main",
            ],
        );
        // Untracked active worktree (protected via active_paths).
        let active_path = slug_dir.join("run-untracked-active");
        run(
            &repo,
            &[
                "worktree",
                "add",
                "--quiet",
                "-b",
                "task/factory-81",
                active_path.to_str().unwrap(),
                "origin/main",
            ],
        );
        // Untracked dirty worktree (must be adopted as DirtySkipped, never deleted silently).
        let dirty_path = slug_dir.join("run-untracked-dirty");
        run(
            &repo,
            &[
                "worktree",
                "add",
                "--quiet",
                "-b",
                "task/factory-82",
                dirty_path.to_str().unwrap(),
                "origin/main",
            ],
        );
        std::fs::write(dirty_path.join("wip.txt"), "unsaved\n").unwrap();

        // `.build-cache` and a non-worktree directory must never be touched.
        let cache_dir = manager.root().join(BUILD_CACHE_DIR_NAME).join(slug);
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::write(cache_dir.join("keep"), "cache").unwrap();
        let non_git_dir = slug_dir.join("plain-folder");
        std::fs::create_dir_all(&non_git_dir).unwrap();
        std::fs::write(non_git_dir.join("note.txt"), "keep").unwrap();

        let active_paths = BTreeSet::from([active_path.clone()]);
        let outcomes = manager
            .sweep_untracked(&BTreeSet::new(), &active_paths, t0)
            .await
            .unwrap();
        assert_eq!(
            outcomes.len(),
            2,
            "expected 1 removed + 1 adopted: {outcomes:?}"
        );
        assert!(
            !clean_path.exists(),
            "clean untracked worktree must be removed"
        );
        assert!(
            !has_ref(&repo, "refs/heads/review/factory-80")
                .await
                .unwrap(),
            "ephemeral review branch for removed untracked worktree must be deleted"
        );
        assert!(
            active_path.exists(),
            "active untracked worktree must remain"
        );
        assert!(
            dirty_path.join("wip.txt").exists(),
            "dirty untracked worktree must not be deleted silently"
        );
        let adopted = manager
            .store()
            .get(&format!("{slug}/run-untracked-dirty"))
            .unwrap()
            .expect("dirty untracked worktree must be adopted into store");
        assert_eq!(adopted.status, WorktreeStatus::DirtySkipped);
        assert!(cache_dir.join("keep").exists());
        assert!(non_git_dir.join("note.txt").exists());

        let trail =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            trail.contains("\"action\":\"untracked_worktree_removed\""),
            "{trail}"
        );
        assert!(
            trail.contains("\"action\":\"untracked_worktree_dirty_adopted\""),
            "{trail}"
        );
    }

    #[test]
    fn prune_worktree_archives_removes_only_expired_patches() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let manager = WorktreeManager::for_home(home);
        let archive_dir = manager.worktree_archive_dir();
        std::fs::create_dir_all(&archive_dir).unwrap();
        let patch = archive_dir.join("demo-run-1.patch");
        std::fs::write(&patch, "# patch\n").unwrap();
        let meta = std::fs::metadata(&patch).unwrap();
        let mtime: Timestamp = chrono::DateTime::<chrono::Utc>::from(meta.modified().unwrap());

        assert_eq!(
            manager.prune_worktree_archives(mtime + TimeDelta::days(13)),
            0
        );
        assert!(patch.exists());
        assert_eq!(
            manager.prune_worktree_archives(
                mtime + WORKTREE_ARCHIVE_RETENTION + TimeDelta::seconds(1)
            ),
            1
        );
        assert!(!patch.exists());
    }

    #[test]
    fn verify_workdir_and_worktree_dir_reject_empty_missing_file_and_missing_git() {
        let dir = tempfile::tempdir().unwrap();
        let err = verify_workdir_exists(Path::new("")).unwrap_err();
        assert!(err.to_string().contains("empty"), "{err:#}");

        let missing = dir.path().join("does-not-exist");
        let err = verify_workdir_exists(&missing).unwrap_err();
        assert!(err.to_string().contains("does not exist"), "{err:#}");

        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, "hi").unwrap();
        let err = verify_workdir_exists(&file).unwrap_err();
        assert!(err.to_string().contains("not a directory"), "{err:#}");

        let plain_dir = dir.path().join("plain-dir");
        std::fs::create_dir_all(&plain_dir).unwrap();
        verify_workdir_exists(&plain_dir).unwrap();
        let err = verify_worktree_dir(&plain_dir).unwrap_err();
        assert!(err.to_string().contains(".git"), "{err:#}");

        std::fs::write(plain_dir.join(".git"), "gitdir: /tmp/example\n").unwrap();
        verify_worktree_dir(&plain_dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn create_verifies_worktree_exists_after_setup_and_records_trail_when_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().join("home"));
        let repo = clone(dir.path(), "main");
        let repo_key = "github.com/example/demo";
        // Opt-in trusted setup hook that deletes the worktree directory itself to prove
        // `WorktreeManager::create` verifies existence after setup hooks run.
        let policy = OrcaSetupPolicy::default().with_script(repo_key, "rm -rf \"$PWD\"");
        let manager = WorktreeManager::for_home(home.clone()).with_orca_setup_policy(policy);
        let spec = NewWorktree {
            base: "origin/main".to_owned(),
            branch: "task/demo-1209".to_owned(),
        };
        let err = manager
            .create(
                &repo,
                Some(repo_key),
                "run-deleted-in-setup",
                &spec,
                WorktreePurpose::Worker,
                at(),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("post_create_setup"),
            "expected post_create_setup verification error, got: {err:#}"
        );
        assert!(
            manager.records().unwrap().is_empty(),
            "failed worktree creation must remove its store record"
        );
        let trail =
            std::fs::read_to_string(home.state_dir().join("worktree-events.jsonl")).unwrap();
        assert!(
            trail.contains("\"action\":\"create_verify_failed\""),
            "Trail Rule event must be recorded: {trail}"
        );
        assert!(trail.contains("\"stage\":\"post_create_setup\""), "{trail}");
    }
}
