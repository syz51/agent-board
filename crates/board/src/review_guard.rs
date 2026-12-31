//! Pre-review git guard for `board update <id> --status review`.
//!
//! Before parking a code task in `review`, deterministically runs
//! `git diff --no-ext-diff --check origin/<base>...HEAD` and a non-mutating
//! `git merge-tree --write-tree --name-only origin/<base> HEAD` check against the latest
//! `origin/<base>`. Refuses locally with an actionable `next:` hint when trailing
//! whitespace, leftover conflict markers, or merge conflicts are detected, so the worker
//! can fix them while its context is still warm.

use std::fmt::Write as _;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use board_proto::{TaskDetail, TaskId};

use crate::ops::Ctx;

/// Timeout for fast local git reads (`rev-parse`, `diff --check`, `merge-tree`).
const LOCAL_TIMEOUT: Duration = Duration::from_secs(15);
/// Timeout for refreshing `origin/<base>` from the remote.
const FETCH_TIMEOUT: Duration = Duration::from_secs(20);
/// Maximum lines shown from `git diff --check` output before truncating.
const MAX_DIFF_LINES: usize = 16;
/// Maximum conflict lines/files shown from `git merge-tree` output before truncating.
const MAX_CONFLICT_LINES: usize = 12;

/// Outcome of inspecting a git worktree before parking a task in `review`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewGitOutcome {
    /// No check was applicable (e.g. unborn HEAD or no `origin/<base>` ref).
    Skipped(&'static str),
    /// Both `diff --check` and `merge-tree --write-tree` passed against `base_ref`.
    Clean {
        base_ref: String,
        warning: Option<String>,
    },
    /// One or more checks failed; includes the full user-facing refusal message with `next:`.
    Refused {
        base_ref: String,
        message: String,
        warning: Option<String>,
    },
}

/// Checks the current git worktree before `board update <id> --status review` sends the
/// server PATCH. Skips cleanly when outside a git repo, when the task explicitly belongs to
/// a different repository, or when the task's current-round notes declare `pr: none`.
pub async fn check_before_review(ctx: &Ctx, id: &TaskId) -> Result<()> {
    let Some(repo_root) = ctx.repo.root.as_deref() else {
        return Ok(());
    };
    let detail = ctx.client.task(id).await?;
    if should_skip_for_task(&detail, ctx.repo.key.as_deref()) {
        return Ok(());
    }
    let repo_key = detail.task.repo.as_deref().or(ctx.repo.key.as_deref());
    let configured_base = ctx.config.base_branch(&id.board(), repo_key);
    check_worktree(repo_root, id, configured_base).await
}

/// Runs the pre-review git checks against `repo_root` and returns an error on refusal.
pub async fn check_worktree(
    repo_root: &Path,
    task_id: &TaskId,
    configured_base: Option<&str>,
) -> Result<()> {
    match inspect_worktree(repo_root, task_id, configured_base).await? {
        ReviewGitOutcome::Skipped(_) => Ok(()),
        ReviewGitOutcome::Clean { warning, .. } => {
            if let Some(warning) = warning {
                eprintln!("board: warning: {warning}");
            }
            Ok(())
        }
        ReviewGitOutcome::Refused {
            message, warning, ..
        } => {
            if let Some(warning) = warning {
                eprintln!("board: warning: {warning}");
            }
            Err(anyhow!("{message}"))
        }
    }
}

/// Whether `detail` should skip the pre-review git guard when run from a worktree with repo
/// key `cwd_repo_key`.
pub(crate) fn should_skip_for_task(detail: &TaskDetail, cwd_repo_key: Option<&str>) -> bool {
    if let (Some(task_repo), Some(cwd_repo)) = (detail.task.repo.as_deref(), cwd_repo_key)
        && !same_repo(task_repo, cwd_repo)
    {
        return true;
    }
    let mut repos = Vec::new();
    if let Some(repo) = detail.task.repo.as_deref() {
        repos.push(repo.to_owned());
    }
    if let Some(repo) = cwd_repo_key
        && !repos.iter().any(|r| same_repo(r, repo))
    {
        repos.push(repo.to_owned());
    }
    crate::daemon::judges::noted_pr_none(detail, &repos)
}

fn same_repo(a: &str, b: &str) -> bool {
    let norm_a = board_proto::canonicalize_task_repo(a, &[b.to_owned()])
        .unwrap_or_else(|| a.trim().to_ascii_lowercase());
    let norm_b = board_proto::canonicalize_task_repo(b, &[a.to_owned()])
        .unwrap_or_else(|| b.trim().to_ascii_lowercase());
    norm_a == norm_b
}

/// Inspects `repo_root` against `origin/<base>` without mutating the working tree, index,
/// or `HEAD`.
pub async fn inspect_worktree(
    repo_root: &Path,
    task_id: &TaskId,
    configured_base: Option<&str>,
) -> Result<ReviewGitOutcome> {
    if !has_ref(repo_root, "HEAD").await? {
        return Ok(ReviewGitOutcome::Skipped("HEAD has no commits"));
    }
    let Some((base, explicit_config)) = resolve_base_branch(repo_root, configured_base).await?
    else {
        return Ok(ReviewGitOutcome::Skipped("no origin/<base> ref found"));
    };

    let remote_ref = format!("origin/{base}");
    let remote_full = format!("refs/remotes/origin/{base}");
    let mut warnings: Vec<String> = Vec::new();

    if has_origin_remote(repo_root).await? {
        let refspec = format!("+refs/heads/{base}:{remote_full}");
        match git(
            repo_root,
            &["fetch", "--quiet", "--no-tags", "origin", &refspec],
            FETCH_TIMEOUT,
        )
        .await
        {
            Ok(out) if out.ok => {}
            Ok(out) => {
                let reason = first_non_empty_line(&out.stderr).unwrap_or("git fetch failed");
                warnings.push(format!(
                    "could not fetch {remote_ref} ({reason}); checking against local {remote_ref}"
                ));
            }
            Err(err) => {
                warnings.push(format!(
                    "could not fetch {remote_ref} ({err:#}); checking against local {remote_ref}"
                ));
            }
        }
    }

    if !has_ref(repo_root, &remote_full).await? {
        if explicit_config {
            let detail = warnings
                .first()
                .map(|w| format!(" ({w})"))
                .unwrap_or_default();
            let message = format!(
                "refusing to park {task_id} in review: configured base ref `{remote_ref}` does not exist locally{detail}\n\
                 next: run `git fetch origin {base}` and retry `board update {task_id} --status review` (or pass `--skip-git-check` for non-code/offline edge cases)."
            );
            return Ok(ReviewGitOutcome::Refused {
                base_ref: remote_ref,
                message,
                warning: None,
            });
        }
        return Ok(ReviewGitOutcome::Skipped("origin/<base> ref missing"));
    }

    // 1. Deterministic whitespace & leftover conflict-marker check across branch commits.
    let range = format!("{remote_ref}...HEAD");
    let diff_out = git(
        repo_root,
        &["diff", "--no-ext-diff", "--check", &range],
        LOCAL_TIMEOUT,
    )
    .await?;
    let diff_issue = if diff_out.ok {
        None
    } else if !diff_out.stdout.trim().is_empty() {
        Some(DiffCheckIssue::Findings(format_bounded_lines(
            &diff_out.stdout,
            MAX_DIFF_LINES,
        )))
    } else {
        Some(DiffCheckIssue::Error(summarize_git_error(
            &diff_out.stderr,
            diff_out.exit_code,
        )))
    };

    // 2. Non-mutating 3-way merge conflict check against origin/<base>.
    let merge_out = git(
        repo_root,
        &[
            "merge-tree",
            "--write-tree",
            "--name-only",
            &remote_ref,
            "HEAD",
        ],
        LOCAL_TIMEOUT,
    )
    .await?;
    let merge_issue = if merge_out.ok {
        None
    } else if merge_out.exit_code == Some(1) {
        let (files, messages) = parse_merge_tree_conflicts(&merge_out.stdout);
        Some(MergeTreeIssue::Conflicts { files, messages })
    } else if is_unsupported_merge_tree_write_tree(&merge_out) {
        warnings.push(
            "installed git does not support `git merge-tree --write-tree`; skipped merge conflict check"
                .to_owned(),
        );
        None
    } else {
        Some(MergeTreeIssue::Error(summarize_git_error(
            &merge_out.stderr,
            merge_out.exit_code,
        )))
    };

    let warning = (!warnings.is_empty()).then(|| warnings.join("; "));
    if diff_issue.is_none() && merge_issue.is_none() {
        return Ok(ReviewGitOutcome::Clean {
            base_ref: remote_ref,
            warning,
        });
    }

    let message = format_refusal(
        task_id,
        &base,
        &remote_ref,
        diff_issue.as_ref(),
        merge_issue.as_ref(),
    );
    Ok(ReviewGitOutcome::Refused {
        base_ref: remote_ref,
        message,
        warning,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DiffCheckIssue {
    Findings(String),
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MergeTreeIssue {
    Conflicts {
        files: Vec<String>,
        messages: Vec<String>,
    },
    Error(String),
}

fn format_refusal(
    task_id: &TaskId,
    base: &str,
    remote_ref: &str,
    diff_issue: Option<&DiffCheckIssue>,
    merge_issue: Option<&MergeTreeIssue>,
) -> String {
    let mut out = String::new();
    match (diff_issue, merge_issue) {
        (Some(diff), None) => {
            match diff {
                DiffCheckIssue::Findings(lines) => {
                    let _ = write!(
                        out,
                        "refusing to park {task_id} in review: `git diff --check {remote_ref}...HEAD` found whitespace or conflict-marker issues:\n{lines}"
                    );
                }
                DiffCheckIssue::Error(err) => {
                    let _ = write!(
                        out,
                        "refusing to park {task_id} in review: `git diff --check {remote_ref}...HEAD` failed: {err}"
                    );
                }
            }
            let _ = write!(
                out,
                "\nnext: fix the whitespace/conflict-marker issues above, commit and push, then re-run `board update {task_id} --status review` (or pass `--skip-git-check` for non-code/offline edge cases)."
            );
        }
        (None, Some(merge)) => {
            match merge {
                MergeTreeIssue::Conflicts { files, messages } => {
                    let details = format_conflict_details(files, messages);
                    let _ = write!(
                        out,
                        "refusing to park {task_id} in review: `git merge-tree --write-tree {remote_ref} HEAD` found merge conflicts against {remote_ref}:\n{details}"
                    );
                }
                MergeTreeIssue::Error(err) => {
                    let _ = write!(
                        out,
                        "refusing to park {task_id} in review: `git merge-tree --write-tree {remote_ref} HEAD` failed: {err}"
                    );
                }
            }
            let _ = write!(
                out,
                "\nnext: run `git fetch origin {base} && git merge {remote_ref}`, resolve the conflicts, re-run checks, commit and push, then re-run `board update {task_id} --status review` (or pass `--skip-git-check` for non-code/offline edge cases)."
            );
        }
        (Some(diff), Some(merge)) => {
            let _ = write!(
                out,
                "refusing to park {task_id} in review: pre-review git checks failed against {remote_ref}:"
            );
            match diff {
                DiffCheckIssue::Findings(lines) => {
                    let _ = write!(
                        out,
                        "\n- `git diff --check {remote_ref}...HEAD` found whitespace or conflict-marker issues:\n{lines}"
                    );
                }
                DiffCheckIssue::Error(err) => {
                    let _ = write!(
                        out,
                        "\n- `git diff --check {remote_ref}...HEAD` failed: {err}"
                    );
                }
            }
            match merge {
                MergeTreeIssue::Conflicts { files, messages } => {
                    let details = format_conflict_details(files, messages);
                    let _ = write!(
                        out,
                        "\n- `git merge-tree --write-tree {remote_ref} HEAD` found merge conflicts:\n{details}"
                    );
                }
                MergeTreeIssue::Error(err) => {
                    let _ = write!(
                        out,
                        "\n- `git merge-tree --write-tree {remote_ref} HEAD` failed: {err}"
                    );
                }
            }
            let _ = write!(
                out,
                "\nnext: run `git fetch origin {base} && git merge {remote_ref}`, resolve the conflicts and whitespace/conflict-marker issues, re-run checks, commit and push, then re-run `board update {task_id} --status review` (or pass `--skip-git-check` for non-code/offline edge cases)."
            );
        }
        (None, None) => unreachable!("format_refusal requires at least one issue"),
    }
    out
}

fn format_conflict_details(files: &[String], messages: &[String]) -> String {
    let items: Vec<String> = if !messages.is_empty() {
        messages.to_vec()
    } else if !files.is_empty() {
        files
            .iter()
            .map(|f| format!("conflicted file: {f}"))
            .collect()
    } else {
        vec!["merge conflicts detected".to_owned()]
    };
    format_bounded_slice(&items, MAX_CONFLICT_LINES)
}

fn format_bounded_lines(text: &str, max_lines: usize) -> String {
    let lines: Vec<String> = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_owned)
        .collect();
    format_bounded_slice(&lines, max_lines)
}

fn format_bounded_slice(lines: &[String], max_lines: usize) -> String {
    let mut out = String::new();
    let shown = lines.len().min(max_lines);
    for (idx, line) in lines.iter().take(shown).enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        out.push_str("  ");
        out.push_str(line);
    }
    let extra = lines.len().saturating_sub(shown);
    if extra > 0 {
        let _ = write!(out, "\n  ... (+{extra} more)");
    }
    out
}

/// Parses `git merge-tree --write-tree --name-only` stdout on exit code 1 into
/// `(conflicted_files, conflict_messages)`.
pub(crate) fn parse_merge_tree_conflicts(stdout: &str) -> (Vec<String>, Vec<String>) {
    let mut lines = stdout.lines();
    // Line 1 is the merged tree OID.
    let _tree_oid = lines.next();
    let mut files = Vec::new();
    for line in lines.by_ref() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        files.push(trimmed.to_owned());
    }
    let mut conflict_messages = Vec::new();
    let mut other_messages = Vec::new();
    for line in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with("CONFLICT") {
            conflict_messages.push(trimmed.to_owned());
        } else {
            other_messages.push(trimmed.to_owned());
        }
    }
    let messages = if !conflict_messages.is_empty() {
        conflict_messages
    } else {
        other_messages
    };
    (files, messages)
}

fn is_unsupported_merge_tree_write_tree(out: &GitOutput) -> bool {
    out.exit_code == Some(129)
        && (out.stderr.contains("unknown option") || out.stderr.contains("usage:"))
}

fn summarize_git_error(stderr: &str, exit_code: Option<i32>) -> String {
    if let Some(line) = first_non_empty_line(stderr) {
        return line.to_owned();
    }
    match exit_code {
        Some(code) => format!("exited with status {code}"),
        None => "terminated by signal".to_owned(),
    }
}

fn first_non_empty_line(text: &str) -> Option<&str> {
    text.lines().map(str::trim).find(|l| !l.is_empty())
}

/// Resolves `(base_branch_name, is_explicit_config)` without a leading `origin/`.
async fn resolve_base_branch(
    repo_root: &Path,
    configured_base: Option<&str>,
) -> Result<Option<(String, bool)>> {
    if let Some(raw) = configured_base.map(str::trim).filter(|s| !s.is_empty()) {
        let name = raw.strip_prefix("origin/").unwrap_or(raw);
        if !crate::worktree::valid_branch_name(name) {
            bail!("invalid configured base branch {raw:?}");
        }
        return Ok(Some((name.to_owned(), true)));
    }
    let head = git(
        repo_root,
        &[
            "symbolic-ref",
            "--quiet",
            "--short",
            "refs/remotes/origin/HEAD",
        ],
        LOCAL_TIMEOUT,
    )
    .await?;
    if head.ok
        && let Some(name) = head.stdout.trim().strip_prefix("origin/")
        && crate::worktree::valid_branch_name(name)
    {
        return Ok(Some((name.to_owned(), false)));
    }
    for candidate in ["main", "master"] {
        let full = format!("refs/remotes/origin/{candidate}");
        if has_ref(repo_root, &full).await? {
            return Ok(Some((candidate.to_owned(), false)));
        }
    }
    Ok(None)
}

async fn has_ref(repo_root: &Path, rev: &str) -> Result<bool> {
    let out = git(
        repo_root,
        &["rev-parse", "--verify", "--quiet", rev],
        LOCAL_TIMEOUT,
    )
    .await?;
    Ok(out.ok)
}

async fn has_origin_remote(repo_root: &Path) -> Result<bool> {
    let out = git(repo_root, &["remote", "get-url", "origin"], LOCAL_TIMEOUT).await?;
    Ok(out.ok)
}

struct GitOutput {
    ok: bool,
    exit_code: Option<i32>,
    stdout: String,
    stderr: String,
}

async fn git(repo_root: &Path, args: &[&str], timeout: Duration) -> Result<GitOutput> {
    let child = tokio::process::Command::new("git")
        .arg("--no-optional-locks")
        .arg("-C")
        .arg(repo_root)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("LC_ALL", "C")
        .env("GIT_TERMINAL_PROMPT", "0")
        .kill_on_drop(true)
        .spawn()
        .context("running git")?;
    let Ok(out) = tokio::time::timeout(timeout, child.wait_with_output()).await else {
        bail!(
            "git {} timed out after {}s in {}",
            args.join(" "),
            timeout.as_secs(),
            repo_root.display()
        );
    };
    let out = out.context("running git")?;
    Ok(GitOutput {
        ok: out.status.success(),
        exit_code: out.status.code(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use board_proto::{Note, NoteKind, Priority, Task, TaskDetail, TaskId, TaskStatus};
    use chrono::{TimeZone as _, Utc};

    use super::*;

    fn git_sync(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("LC_ALL", "C")
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {args:?} in {} failed:\nstdout: {}\nstderr: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }

    fn init_clone_with_origin(default_branch: &str) -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let origin = dir.path().join("origin.git");
        let seed = dir.path().join("seed");
        let work = dir.path().join("work");
        std::fs::create_dir_all(&origin).unwrap();
        std::fs::create_dir_all(&seed).unwrap();

        git_sync(&origin, &["init", "--bare", "-q"]);
        git_sync(&seed, &["init", "-q", "-b", default_branch]);
        git_sync(&seed, &["config", "user.email", "test@example.com"]);
        git_sync(&seed, &["config", "user.name", "Test"]);
        std::fs::write(seed.join("lib.rs"), "pub fn base() -> u32 {\n    1\n}\n").unwrap();
        std::fs::write(seed.join("other.rs"), "pub fn other() {}\n").unwrap();
        git_sync(&seed, &["add", "."]);
        git_sync(&seed, &["commit", "-q", "-m", "init"]);
        git_sync(
            &seed,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        git_sync(&seed, &["push", "-q", "-u", "origin", default_branch]);
        git_sync(
            &origin,
            &[
                "symbolic-ref",
                "HEAD",
                &format!("refs/heads/{default_branch}"),
            ],
        );

        let out = Command::new("git")
            .args([
                "clone",
                "-q",
                origin.to_str().unwrap(),
                work.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "git clone failed");
        git_sync(&work, &["config", "user.email", "test@example.com"]);
        git_sync(&work, &["config", "user.name", "Test"]);

        (dir, seed, work)
    }

    fn tid() -> TaskId {
        "agent-board-1044".parse().unwrap()
    }

    fn sample_detail(repo: Option<&str>, notes: Vec<Note>) -> TaskDetail {
        let at = Utc.with_ymd_and_hms(2026, 12, 25, 18, 0, 0).unwrap();
        let id = tid();
        TaskDetail {
            task: Task {
                board: id.board(),
                id,
                parent: None,
                title: "Guard review".into(),
                body: String::new(),
                acceptance: String::new(),
                status: TaskStatus::Doing,
                priority: Priority::P2,
                rank: None,
                blocked_reason: None,
                owner: None,
                owner_stale: false,
                proposal: false,
                is_proposal: None,
                blockers: Vec::new(),
                ready: true,
                blockers_closed: false,
                not_before: None,
                auto: true,
                created_by: "t3:creator".parse().unwrap(),
                version: 1,
                feedback: None,
                summary: None,
                child_count: 0,
                owner_handle: None,
                snippet: None,
                any_word: false,
                dropped_words: Vec::new(),
                partial_matches: 0,
                partial_match_boards: Vec::new(),
                repo: repo.map(str::to_owned),
                weight: None,
                resource_units: None,
                requires: Vec::new(),
                tolerations: Vec::new(),
                conflict_keys: Vec::new(),
                affinity: None,
                preferred_runner: None,
                origin: None,
                size: None,
                cooled_at: None,
                ready_at: None,
                report_count: 0,
                effective_priority: None,
                expedited: false,
                wait_for_device: None,
                claim_held: None,
                created_at: at,
                updated_at: at,
            },
            notes,
            evidence: Vec::new(),
            blocks: Vec::new(),
            children: Vec::new(),
            child_tasks: Vec::new(),
            asks: Vec::new(),
            history: Vec::new(),
            handles: std::collections::BTreeMap::new(),
        }
    }

    fn make_note(id: i64, agent: &str, text: &str) -> Note {
        Note {
            id,
            task: tid(),
            agent: agent.parse().unwrap(),
            kind: NoteKind::Note,
            text: text.to_owned(),
            at: Utc.with_ymd_and_hms(2026, 12, 25, 18, 10, 0).unwrap(),
        }
    }

    #[test]
    fn parse_merge_tree_conflicts_extracts_files_and_conflict_messages() {
        let sample = "\
98033e7c2a82885e684413b8fdc4c8723d83a677
src/a.rs
src/b.rs

Auto-merging src/a.rs
CONFLICT (content): Merge conflict in src/a.rs
CONFLICT (modify/delete): src/b.rs deleted in HEAD and modified in origin/main.
";
        let (files, messages) = parse_merge_tree_conflicts(sample);
        assert_eq!(files, vec!["src/a.rs", "src/b.rs"]);
        assert_eq!(
            messages,
            vec![
                "CONFLICT (content): Merge conflict in src/a.rs",
                "CONFLICT (modify/delete): src/b.rs deleted in HEAD and modified in origin/main.",
            ]
        );
    }

    #[test]
    fn format_bounded_lines_truncates_cleanly() {
        let raw = (1..=5)
            .map(|i| format!("line-{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let out = format_bounded_lines(&raw, 3);
        assert_eq!(out, "  line-1\n  line-2\n  line-3\n  ... (+2 more)");
    }

    #[test]
    fn should_skip_for_task_respects_pr_none_and_repo_mismatch() {
        // Explicit `pr: none` skips.
        let pr_none = sample_detail(
            Some("github.com/org/repo"),
            vec![make_note(1, "t3:worker", "Verified config.\npr: none")],
        );
        assert!(should_skip_for_task(&pr_none, Some("github.com/org/repo")));

        // Prose mentioning `pr: none` does NOT skip.
        let prose = sample_detail(
            Some("github.com/org/repo"),
            vec![make_note(
                1,
                "t3:worker",
                "Fixed pr: none handling in guard.",
            )],
        );
        assert!(!should_skip_for_task(&prose, Some("github.com/org/repo")));

        // Newer same-repo PR URL overrides an earlier `pr: none`.
        let overridden = sample_detail(
            Some("github.com/org/repo"),
            vec![
                make_note(1, "t3:worker", "pr: none"),
                make_note(2, "t3:worker", "Opened https://github.com/org/repo/pull/99"),
            ],
        );
        assert!(!should_skip_for_task(
            &overridden,
            Some("github.com/org/repo")
        ));

        // Task belonging to another repo skips.
        let other_repo = sample_detail(Some("github.com/org/other"), Vec::new());
        assert!(should_skip_for_task(
            &other_repo,
            Some("github.com/org/repo")
        ));
    }

    #[tokio::test]
    async fn inspect_worktree_passes_on_clean_and_non_conflicting_branches() {
        let (_dir, seed, work) = init_clone_with_origin("main");
        git_sync(&work, &["checkout", "-q", "-b", "task/agent-board-1044"]);
        std::fs::write(work.join("lib.rs"), "pub fn base() -> u32 {\n    2\n}\n").unwrap();
        git_sync(&work, &["commit", "-q", "-am", "clean edit"]);

        // Push a non-conflicting sibling commit to origin/main without fetching in `work`.
        std::fs::write(seed.join("other.rs"), "pub fn other() -> u32 { 7 }\n").unwrap();
        git_sync(&seed, &["commit", "-q", "-am", "sibling change"]);
        git_sync(&seed, &["push", "-q", "origin", "main"]);

        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        assert_eq!(
            outcome,
            ReviewGitOutcome::Clean {
                base_ref: "origin/main".to_owned(),
                warning: None,
            }
        );
    }

    #[tokio::test]
    async fn inspect_worktree_refuses_trailing_whitespace_and_conflict_markers() {
        let (_dir, _seed, work) = init_clone_with_origin("main");
        git_sync(&work, &["checkout", "-q", "-b", "task/agent-board-1044"]);
        std::fs::write(work.join("lib.rs"), "pub fn base() -> u32 {   \n    2\n}\n").unwrap();
        git_sync(&work, &["commit", "-q", "-am", "trailing spaces"]);

        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        let ReviewGitOutcome::Refused {
            base_ref, message, ..
        } = outcome
        else {
            panic!("expected Refused, got {outcome:?}");
        };
        assert_eq!(base_ref, "origin/main");
        assert!(
            message.contains("git diff --check origin/main...HEAD"),
            "{message}"
        );
        assert!(message.contains("trailing whitespace"), "{message}");
        assert!(message.contains("--skip-git-check"), "{message}");
        assert!(message.contains("\nnext: "), "{message}");

        // Leftover conflict marker is also caught by `git diff --check`.
        std::fs::write(
            work.join("lib.rs"),
            "pub fn base() -> u32 {\n<<<<<<< HEAD\n    2\n=======\n    3\n>>>>>>> main\n}\n",
        )
        .unwrap();
        git_sync(&work, &["commit", "-q", "-am", "leftover conflict marker"]);
        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        let ReviewGitOutcome::Refused { message, .. } = outcome else {
            panic!("expected Refused for conflict marker, got {outcome:?}");
        };
        assert!(message.contains("leftover conflict marker"), "{message}");
    }

    #[tokio::test]
    async fn inspect_worktree_fetches_and_refuses_merge_conflicts_then_passes_after_merge() {
        let (_dir, seed, work) = init_clone_with_origin("main");
        git_sync(&work, &["checkout", "-q", "-b", "task/agent-board-1044"]);
        std::fs::write(work.join("lib.rs"), "pub fn base() -> u32 {\n    10\n}\n").unwrap();
        git_sync(&work, &["commit", "-q", "-am", "worker edit"]);

        // Push a conflicting change to origin/main without fetching in `work`.
        std::fs::write(seed.join("lib.rs"), "pub fn base() -> u32 {\n    99\n}\n").unwrap();
        git_sync(&seed, &["commit", "-q", "-am", "conflicting main edit"]);
        git_sync(&seed, &["push", "-q", "origin", "main"]);

        // Guard fetches origin/main and catches the conflict without mutating `work`.
        let head_before = Command::new("git")
            .args(["-C", work.to_str().unwrap(), "rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout;
        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        let head_after = Command::new("git")
            .args(["-C", work.to_str().unwrap(), "rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout;
        assert_eq!(head_before, head_after, "guard must not mutate HEAD");

        let ReviewGitOutcome::Refused {
            base_ref, message, ..
        } = outcome
        else {
            panic!("expected Refused, got {outcome:?}");
        };
        assert_eq!(base_ref, "origin/main");
        assert!(
            message.contains("git merge-tree --write-tree origin/main HEAD"),
            "{message}"
        );
        assert!(message.contains("lib.rs"), "{message}");
        assert!(
            message.contains("git fetch origin main && git merge origin/main"),
            "{message}"
        );
        assert!(message.contains("--skip-git-check"), "{message}");

        // After resolving the merge conflict with origin/main, the guard passes cleanly.
        let merge_status = Command::new("git")
            .args(["-C", work.to_str().unwrap(), "merge", "origin/main"])
            .output()
            .unwrap();
        assert!(!merge_status.status.success(), "expected merge conflict");
        std::fs::write(work.join("lib.rs"), "pub fn base() -> u32 {\n    109\n}\n").unwrap();
        git_sync(&work, &["add", "lib.rs"]);
        git_sync(&work, &["commit", "-q", "-m", "merge origin/main"]);

        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        assert_eq!(
            outcome,
            ReviewGitOutcome::Clean {
                base_ref: "origin/main".to_owned(),
                warning: None,
            }
        );
    }

    #[tokio::test]
    async fn inspect_worktree_reports_both_diff_check_and_merge_conflict_together() {
        let (_dir, seed, work) = init_clone_with_origin("main");
        git_sync(&work, &["checkout", "-q", "-b", "task/agent-board-1044"]);
        std::fs::write(
            work.join("lib.rs"),
            "pub fn base() -> u32 {   \n    10\n}\n",
        )
        .unwrap();
        git_sync(
            &work,
            &["commit", "-q", "-am", "worker edit with trailing ws"],
        );

        std::fs::write(seed.join("lib.rs"), "pub fn base() -> u32 {\n    99\n}\n").unwrap();
        git_sync(&seed, &["commit", "-q", "-am", "conflicting main edit"]);
        git_sync(&seed, &["push", "-q", "origin", "main"]);

        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        let ReviewGitOutcome::Refused { message, .. } = outcome else {
            panic!("expected Refused, got {outcome:?}");
        };
        assert!(
            message.contains("git diff --check origin/main...HEAD"),
            "{message}"
        );
        assert!(
            message.contains("git merge-tree --write-tree origin/main HEAD"),
            "{message}"
        );
        assert!(message.contains("trailing whitespace"), "{message}");
        assert!(message.contains("lib.rs"), "{message}");
    }

    #[tokio::test]
    async fn inspect_worktree_honors_configured_base_branch_and_linked_worktree() {
        let (dir, seed, work) = init_clone_with_origin("main");
        // Create a `fork` base branch on origin and push a conflicting commit to it.
        git_sync(&seed, &["checkout", "-q", "-b", "fork"]);
        git_sync(&seed, &["push", "-q", "-u", "origin", "fork"]);

        // Create a linked git worktree off `fork`.
        git_sync(&work, &["fetch", "-q", "origin", "fork"]);
        let wt = dir.path().join("linked-wt");
        git_sync(
            &work,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "task/agent-board-1044",
                wt.to_str().unwrap(),
                "origin/fork",
            ],
        );
        std::fs::write(wt.join("lib.rs"), "pub fn base() -> u32 {\n    42\n}\n").unwrap();
        git_sync(&wt, &["commit", "-q", "-am", "worker fork edit"]);

        std::fs::write(seed.join("lib.rs"), "pub fn base() -> u32 {\n    84\n}\n").unwrap();
        git_sync(&seed, &["commit", "-q", "-am", "conflicting fork edit"]);
        git_sync(&seed, &["push", "-q", "origin", "fork"]);

        let outcome = inspect_worktree(&wt, &tid(), Some("fork")).await.unwrap();
        let ReviewGitOutcome::Refused {
            base_ref, message, ..
        } = outcome
        else {
            panic!("expected Refused against origin/fork, got {outcome:?}");
        };
        assert_eq!(base_ref, "origin/fork");
        assert!(
            message.contains("git fetch origin fork && git merge origin/fork"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn inspect_worktree_falls_back_to_local_ref_when_fetch_fails_and_skips_originless() {
        let (dir, _seed, work) = init_clone_with_origin("main");
        git_sync(&work, &["checkout", "-q", "-b", "task/agent-board-1044"]);
        std::fs::write(work.join("lib.rs"), "pub fn base() -> u32 {\n    2\n}\n").unwrap();
        git_sync(&work, &["commit", "-q", "-am", "clean edit"]);
        // Break origin URL to simulate offline / unreachable remote.
        git_sync(
            &work,
            &[
                "remote",
                "set-url",
                "origin",
                "/nonexistent/offline/origin.git",
            ],
        );

        let outcome = inspect_worktree(&work, &tid(), None).await.unwrap();
        let ReviewGitOutcome::Clean { base_ref, warning } = outcome else {
            panic!("expected Clean with fetch warning, got {outcome:?}");
        };
        assert_eq!(base_ref, "origin/main");
        assert!(
            warning
                .as_deref()
                .is_some_and(|w| w.contains("could not fetch origin/main")),
            "{warning:?}"
        );

        // Originless repo with no refs/remotes/origin/* skips cleanly.
        let local_only = dir.path().join("local-only");
        std::fs::create_dir_all(&local_only).unwrap();
        git_sync(&local_only, &["init", "-q", "-b", "main"]);
        git_sync(&local_only, &["config", "user.email", "test@example.com"]);
        git_sync(&local_only, &["config", "user.name", "Test"]);
        std::fs::write(local_only.join("a.txt"), "hello\n").unwrap();
        git_sync(&local_only, &["add", "."]);
        git_sync(&local_only, &["commit", "-q", "-m", "init"]);

        let skipped = inspect_worktree(&local_only, &tid(), None).await.unwrap();
        assert!(
            matches!(skipped, ReviewGitOutcome::Skipped(_)),
            "{skipped:?}"
        );
    }

    #[test]
    fn same_repo_matches_bare_owner_repo_across_hosts() {
        assert!(same_repo("acme/widget", "github.com/acme/widget"));
        assert!(same_repo("acme/widget", "gitlab.com/acme/widget"));
        assert!(same_repo("gitlab.com/acme/widget", "acme/widget"));
        assert!(same_repo("local/masters", "local/masters"));
        assert!(!same_repo(
            "https://local/masters",
            "github.com/local/masters"
        ));
        assert!(!same_repo(
            "gitlab.com/acme/widget",
            "github.com/acme/widget"
        ));
    }
}
