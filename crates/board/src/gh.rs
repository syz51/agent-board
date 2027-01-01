//! The pull requests of daemon dispatch (`docs/DESIGN.md`, "Daemon dispatch", Merging and
//! finishing), read and merged with the `gh` CLI.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};
use futures_util::future::BoxFuture;
use serde_json::Value;

/// A pull request as `gh pr view --json` gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequest {
    pub url: String,
    pub state: PrState,
    pub draft: bool,
    /// The branch it merges into.
    pub base_ref: String,
    /// The branch it merges from.
    pub head_ref: String,
    /// The commit its branch is at.
    pub head_oid: String,
    /// Its branch is in another repository (a fork) than its base.
    pub cross_repository: bool,
    /// The commit that merged it.
    pub merge_commit: Option<String>,
    pub merge_state: MergeState,
    /// `true` when GitHub reports an open draft PR as `mergeable == "MERGEABLE"` and
    /// `mergeStateStatus == "DRAFT"` (not `BLOCKED`, `BEHIND`, `DIRTY`, or `UNKNOWN`),
    /// meaning only draft status holds merge.
    pub draft_mergeable: bool,
    pub review_decision: ReviewDecision,
    pub checks: Checks,
    /// Check names that explicitly succeeded (`SUCCESS`) on `head_oid`; empty when no
    /// passing checks ran (e.g. empty `statusCheckRollup` or only `SKIPPED`/`NEUTRAL`).
    pub passed_checks: Vec<String>,
    /// Check names on `head_oid` that GitHub Actions refused to start for recognized
    /// billing/budget reasons (`parse_billing_skipped_jobs`), populated only when zero
    /// non-billing checks failed on `head_oid`. Allows callers to defer instead of voiding
    /// a standing `review: pass` on pure billing/infra refusals.
    pub billing_refused_checks: Vec<String>,
}

impl PullRequest {
    /// Whether `checks` is [`Checks::Failed`] solely because of recognized GitHub Actions
    /// billing/budget refusals (zero non-billing check failures on `head_oid`).
    pub fn only_billing_refused_failures(&self) -> bool {
        matches!(self.checks, Checks::Failed(ref names) if !names.is_empty())
            && !self.billing_refused_checks.is_empty()
    }
}

/// Whether GitHub's review rules are satisfied (`reviewDecision`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReviewDecision {
    /// No review requirement applies, or GitHub omitted the field.
    #[default]
    None,
    /// Approved by the required reviewers.
    Approved,
    /// A required review is still missing.
    ReviewRequired,
    /// A reviewer requested changes.
    ChangesRequested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrState {
    Open,
    Merged,
    Closed,
}

/// Whether GitHub would merge the pull request now (`mergeStateStatus`, `mergeable`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeState {
    /// Nothing holds the merge.
    Clean,
    /// The base branch requires the head to be up to date, and it is not.
    Behind,
    /// The head conflicts with the base.
    Conflict,
    /// GitHub is still asynchronously computing mergeability (typically right after a push
    /// or base-branch merge) and transiently returned `UNKNOWN`.
    Unknown,
    /// Held: required checks or reviews are missing, or it is a draft.
    Waits,
}

/// The pull request's checks, taken together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checks {
    /// Every check ended well, or there is none.
    Passed,
    /// At least one still runs, and none failed.
    Pending,
    /// These failed.
    Failed(Vec<String>),
}

/// What `gh pr update-branch` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Updated {
    /// The base branch was merged into the head.
    Done,
    /// The base branch conflicts with the head.
    Conflict,
}

/// What `gh pr merge` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeSubmit {
    /// `gh pr merge` exited cleanly.
    Submitted,
    /// GitHub reported the pull request's merge is already in progress or already completed
    /// (for example, auto-merge raced with `gh pr merge`). Callers should re-read PR state.
    AlreadyInProgress,
}

/// Returns `true` when `gh pr merge` failed solely because GitHub is already merging or has
/// already merged the pull request.
pub(crate) fn is_merge_already_in_progress_stderr(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("merge already in progress") || lower.contains("already merged")
}

/// One review submitted on a pull request, extracted from `gh pr view --json reviews`
/// (or a forwarded GitHub webhook payload).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrReviewItem {
    pub id: String,
    pub author_login: String,
    #[serde(default)]
    pub author_is_bot: bool,
    pub state: String,
    #[serde(default)]
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_at: Option<String>,
}

/// One issue/PR comment extracted from `gh pr view --json comments` (or webhook).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrCommentItem {
    pub id: String,
    pub author_login: String,
    #[serde(default)]
    pub author_is_bot: bool,
    #[serde(default)]
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

/// Latest commit metadata on the PR head branch (used to distinguish base-branch update
/// merges from direct human push takeovers).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrHeadCommit {
    pub oid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_login: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_name: Option<String>,
    #[serde(default)]
    pub message_headline: String,
    #[serde(default)]
    pub is_merge_commit: bool,
}

/// Full pull request observation used by the Layer-4 PR watch reactor (`board pr watch`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrWatchSnapshot {
    pub pr: PullRequest,
    pub reviews: Vec<PrReviewItem>,
    pub comments: Vec<PrCommentItem>,
    pub head_commit: Option<PrHeadCommit>,
}

impl PrWatchSnapshot {
    pub fn from_pull_request(pr: PullRequest) -> Self {
        Self {
            pr,
            reviews: Vec::new(),
            comments: Vec::new(),
            head_commit: None,
        }
    }
}

/// The pull request commands the dispatcher needs. Each runs in `project`, a checkout of
/// the repository, and names the pull request by its URL.
pub trait Gh: Send + Sync {
    fn view<'a>(&'a self, project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>>;

    /// Reads an enriched pull request snapshot (including reviews, comments, and latest head
    /// commit metadata) for the Layer-4 PR watch reactor. Defaults to [`Self::view`] with
    /// empty reviews/comments so existing test mocks continue working unchanged.
    fn watch_snapshot<'a>(
        &'a self,
        project: &'a Path,
        pr: &'a str,
    ) -> BoxFuture<'a, Result<PrWatchSnapshot>> {
        Box::pin(async move {
            let pr = self.view(project, pr).await?;
            Ok(PrWatchSnapshot::from_pull_request(pr))
        })
    }

    /// Marks a draft pull request ready for review (`gh pr ready`).
    fn ready<'a>(&'a self, project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Merges the base branch into the pull request's branch.
    fn update_branch<'a>(
        &'a self,
        project: &'a Path,
        pr: &'a str,
    ) -> BoxFuture<'a, Result<Updated>>;

    /// Merges the pull request by the repository's rules: with a merge commit where the
    /// repository allows one, else squashed, else rebased. Only while its branch is still
    /// at `head`, the commit whose checks were read. Returns [`MergeSubmit::AlreadyInProgress`]
    /// instead of an error when GitHub reports a merge is already in progress or completed.
    fn merge<'a>(
        &'a self,
        project: &'a Path,
        pr: &'a str,
        head: &'a str,
    ) -> BoxFuture<'a, Result<MergeSubmit>>;

    /// Checks the latest status of named check run `check_name` (for example `"image"`) on
    /// commit `sha` in the repository of `pr_url` (or `project`).
    fn commit_check_status<'a>(
        &'a self,
        _project: &'a Path,
        _pr_url: Option<&'a str>,
        _sha: &'a str,
        _check_name: &'a str,
    ) -> BoxFuture<'a, Result<Checks>> {
        Box::pin(async { Ok(Checks::Passed) })
    }

    /// Lists distinct 40-char commit SHAs (newest first) on `branch` whose latest
    /// `workflow_file` run succeeded (for example `ci.yml` on `main`). Used by deterministic
    /// after-merge deploys to discover a newer green `main` descendant commit when an
    /// intermediate merge commit's own CI run was skipped (scheduled `main` CI) or cancelled.
    fn recent_successful_workflow_shas<'a>(
        &'a self,
        _project: &'a Path,
        _pr_url: Option<&'a str>,
        _workflow_file: &'a str,
        _branch: &'a str,
    ) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Finds the newest open pull request in `project`'s repository whose head branch is
    /// `head_branch` (`gh pr list --head <branch> --state open --limit 1 --json ...`), if any.
    /// Used when resuming a worker on an existing remote task branch whose draft/open PR was
    /// not yet noted on the board.
    fn find_open_pr_for_branch<'a>(
        &'a self,
        _project: &'a Path,
        _head_branch: &'a str,
    ) -> BoxFuture<'a, Result<Option<PullRequest>>> {
        Box::pin(async { Ok(None) })
    }
}

/// The fields [`parse_pull_request`] reads.
const VIEW_FIELDS: &str = "url,state,isDraft,baseRefName,headRefName,headRefOid,isCrossRepository,mergeCommit,mergeStateStatus,mergeable,reviewDecision,statusCheckRollup";
/// The fields [`parse_pr_watch_snapshot`] reads for Layer-4 PR watching.
const WATCH_VIEW_FIELDS: &str = "url,state,isDraft,baseRefName,headRefName,headRefOid,isCrossRepository,mergeCommit,mergeStateStatus,mergeable,reviewDecision,statusCheckRollup,reviews,comments,commits";

const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a repository's allowed merge method (`gh repo view`) stays cached per process.
const REPO_VIEW_CACHE_TTL: Duration = Duration::from_secs(3600);

/// Extra `gh pr view` reads when GitHub returns transient `UNKNOWN` mergeability on an open
/// non-draft PR (e.g., seconds after a sibling PR merged into the base branch).
const UNKNOWN_MERGEABLE_RETRIES: usize = 2;

/// Delay between bounded transient `UNKNOWN` mergeability retries in [`GhCli::view`].
const UNKNOWN_MERGEABLE_RETRY_DELAY: Duration = Duration::from_secs(2);

/// GitHub records each Actions job it never started for billing as a failed check run with no
/// steps and one failure-level annotation, on path `.github`, whose message starts with one of
/// these prefixes. GitHub may add notice-level annotations on `.github`, such as a runner label's
/// migration notice.
const BILLING_ANNOTATION_PREFIXES: &[&str] = &[
    "The job was not started because recent account payments have failed or your spending limit",
    "The job was not started because an Actions budget is preventing further use.",
];

/// Failed check runs in the head commit's GitHub Actions suites (`appId: 15368` on github.com),
/// with their step count and annotations. On another host the call finds no suites, so failed
/// jobs stay failed.
const FAILED_RUNS_QUERY: &str = "\
query($owner: String!, $name: String!, $oid: GitObjectID!) { \
  repository(owner: $owner, name: $name) { \
    object(oid: $oid) { \
      ... on Commit { \
        checkSuites(last: 20, filterBy: {appId: 15368}) { \
          nodes { \
            app { slug } \
            checkRuns(last: 100, filterBy: {checkType: LATEST, conclusions: [FAILURE]}) { \
              nodes { \
                databaseId \
                steps(first: 1) { totalCount } \
                annotations(first: 10) { \
                  totalCount \
                  nodes { path message annotationLevel } \
                } \
              } \
            } \
          } \
        } \
      } \
    } \
  } \
}";

/// The real `gh` binary.
#[derive(Debug, Clone)]
pub struct GhCli {
    pub bin: PathBuf,
    merge_flag_cache: Arc<Mutex<BTreeMap<String, (&'static str, Instant)>>>,
    unknown_retry_delay: Duration,
}

impl GhCli {
    /// Creates a `GhCli` wrapping `bin` with an empty repository merge-method cache.
    pub fn new(bin: PathBuf) -> Self {
        Self {
            bin,
            merge_flag_cache: Arc::new(Mutex::new(BTreeMap::new())),
            unknown_retry_delay: UNKNOWN_MERGEABLE_RETRY_DELAY,
        }
    }

    #[cfg(test)]
    fn with_unknown_retry_delay(mut self, delay: Duration) -> Self {
        self.unknown_retry_delay = delay;
        self
    }

    /// `gh` from `PATH`, else from where Homebrew or a package puts it: a daemon started by
    /// the system has a short `PATH`.
    pub fn locate() -> Self {
        let on_path = std::env::var_os("PATH")
            .map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
            .unwrap_or_default();
        let bin = on_path
            .into_iter()
            .chain(["/opt/homebrew/bin", "/usr/local/bin", "/usr/bin"].map(PathBuf::from))
            .map(|dir| dir.join("gh"))
            .find(|bin| bin.is_file())
            .unwrap_or_else(|| PathBuf::from("gh"));
        Self::new(bin)
    }

    /// Runs `gh <args>` in `project` and returns (exit success, stdout, stderr).
    async fn run(&self, project: &Path, args: &[&str]) -> Result<(bool, String, String)> {
        let child = tokio::process::Command::new(&self.bin)
            .args(args)
            .current_dir(project)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Never waits on a prompt.
            .env("GH_PROMPT_DISABLED", "1")
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("running {}", self.bin.display()))?;
        let Ok(out) = tokio::time::timeout(COMMAND_TIMEOUT, child.wait_with_output()).await else {
            bail!("gh {} timed out", args.join(" "));
        };
        let out = out.with_context(|| format!("running {}", self.bin.display()))?;
        Ok((
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ))
    }

    /// The flag of the first merge method the pull request's repository allows (cached per repo).
    async fn merge_flag(&self, project: &Path, pr: &str) -> Result<&'static str> {
        let repo = repo_of(pr).with_context(|| format!("{pr} is no pull request URL"))?;
        {
            let guard = self
                .merge_flag_cache
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(&(flag, cached_at)) = guard.get(&repo)
                && cached_at.elapsed() < REPO_VIEW_CACHE_TTL
            {
                return Ok(flag);
            }
        }
        let args = [
            "repo",
            "view",
            &repo,
            "--json",
            "mergeCommitAllowed,squashMergeAllowed,rebaseMergeAllowed",
        ];
        let (ok, stdout, stderr) = self.run(project, &args).await?;
        if !ok {
            bail!("gh repo view failed: {}", stderr.trim());
        }
        let value: Value = serde_json::from_str(&stdout).context("gh repo view --json")?;
        let flag = merge_flag(&value);
        self.merge_flag_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(repo, (flag, Instant::now()));
        Ok(flag)
    }

    /// The check-run ids of failed Actions jobs on `head_oid` that GitHub never started for
    /// billing. Called only when every failed check in `statusCheckRollup` is a failed Actions
    /// job, so ordinary pull requests incur no extra GraphQL call.
    async fn billing_skipped_jobs(
        &self,
        project: &Path,
        pr: &str,
        head_oid: &str,
    ) -> Result<BTreeSet<String>> {
        let Some((host, owner, name)) = repo_parts(pr) else {
            return Ok(BTreeSet::new());
        };
        let query_arg = format!("query={FAILED_RUNS_QUERY}");
        let owner_arg = format!("owner={owner}");
        let name_arg = format!("name={name}");
        let oid_arg = format!("oid={head_oid}");
        let args = [
            "api",
            "--hostname",
            host,
            "graphql",
            "-f",
            &query_arg,
            "-f",
            &owner_arg,
            "-f",
            &name_arg,
            "-f",
            &oid_arg,
        ];
        let (ok, stdout, stderr) = self.run(project, &args).await?;
        if !ok {
            bail!(
                "gh api graphql failed reading Actions check annotations: {}",
                stderr.trim()
            );
        }
        let value: Value = serde_json::from_str(&stdout).context("gh api graphql")?;
        if value["data"]["repository"]["object"].is_null()
            && value["errors"]
                .as_array()
                .is_some_and(|errors| !errors.is_empty())
        {
            bail!("gh api graphql returned errors reading Actions check annotations");
        }
        Ok(parse_billing_skipped_jobs(&value))
    }

    /// Whether `base_ref` has commits not contained in `head_oid`, queried via GitHub's
    /// compare API (`compare/{head}...{base}?per_page=1`). Fails closed on invalid inputs,
    /// non-zero `gh` exit, or malformed JSON so behind-base PRs are never merged as `Clean`.
    async fn base_is_ahead_of_head(
        &self,
        project: &Path,
        pr: &str,
        head_oid: &str,
        base_ref: &str,
    ) -> Result<bool> {
        let (host, owner, name) =
            repo_parts(pr).with_context(|| format!("{pr} is no pull request URL"))?;
        if head_oid.is_empty() {
            bail!("pull request {pr} has an empty headRefOid");
        }
        if base_ref.is_empty() {
            bail!("pull request {pr} has an empty baseRefName");
        }
        let encoded_head = crate::client::enc(head_oid);
        let encoded_base = crate::client::enc(base_ref);
        let endpoint =
            format!("repos/{owner}/{name}/compare/{encoded_head}...{encoded_base}?per_page=1");
        let args = ["api", "--hostname", host, &endpoint];
        let (ok, stdout, stderr) = self.run(project, &args).await?;
        if !ok {
            bail!("gh api {endpoint} failed: {}", stderr.trim());
        }
        let value: Value = serde_json::from_str(&stdout).context("gh api compare JSON")?;
        Ok(parse_compare_ahead_by(&value)? > 0)
    }

    async fn view_with_fields(
        &self,
        project: &Path,
        pr: &str,
        fields: &str,
    ) -> Result<(Value, PullRequest)> {
        let mut attempt = 0usize;
        let (value, mut parsed, all_failed_are_actions) = loop {
            let (ok, stdout, stderr) = self
                .run(project, &["pr", "view", pr, "--json", fields])
                .await?;
            if !ok {
                bail!("gh pr view failed: {}", stderr.trim());
            }
            let value: Value = serde_json::from_str(&stdout).context("gh pr view --json")?;
            let empty = BTreeSet::new();
            let (parsed, all_failed_are_actions) = parse_pull_request_classified(&value, &empty)?;
            if parsed.state == PrState::Open
                && !parsed.draft
                && parsed.merge_state == MergeState::Unknown
                && attempt < UNKNOWN_MERGEABLE_RETRIES
            {
                attempt += 1;
                if !self.unknown_retry_delay.is_zero() {
                    tokio::time::sleep(self.unknown_retry_delay).await;
                }
                continue;
            }
            break (value, parsed, all_failed_are_actions);
        };
        if parsed.state == PrState::Open && all_failed_are_actions {
            let skipped = self
                .billing_skipped_jobs(project, &parsed.url, &parsed.head_oid)
                .await?;
            if !skipped.is_empty() {
                let pr_repo = repo_of(&parsed.url);
                let classified =
                    classify_checks(&value["statusCheckRollup"], pr_repo.as_deref(), &skipped);
                parsed.checks = classified.checks;
                parsed.passed_checks = classified.passed_checks;
                parsed.billing_refused_checks = classified.billing_refused_checks;
                if matches!(parsed.merge_state, MergeState::Clean | MergeState::Unknown)
                    && self
                        .base_is_ahead_of_head(
                            project,
                            &parsed.url,
                            &parsed.head_oid,
                            &parsed.base_ref,
                        )
                        .await?
                {
                    parsed.merge_state = MergeState::Behind;
                }
            }
        }
        Ok((value, parsed))
    }
}

impl Gh for GhCli {
    fn view<'a>(&'a self, project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
        Box::pin(async move {
            let (_value, parsed) = self.view_with_fields(project, pr, VIEW_FIELDS).await?;
            Ok(parsed)
        })
    }

    fn watch_snapshot<'a>(
        &'a self,
        project: &'a Path,
        pr: &'a str,
    ) -> BoxFuture<'a, Result<PrWatchSnapshot>> {
        Box::pin(async move {
            let (value, pr_parsed) = self
                .view_with_fields(project, pr, WATCH_VIEW_FIELDS)
                .await?;
            Ok(parse_pr_watch_extras(&value, pr_parsed))
        })
    }

    fn ready<'a>(&'a self, project: &'a Path, pr: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (ok, _, stderr) = self.run(project, &["pr", "ready", pr]).await?;
            if !ok {
                bail!("gh pr ready failed: {}", stderr.trim());
            }
            Ok(())
        })
    }

    fn update_branch<'a>(
        &'a self,
        project: &'a Path,
        pr: &'a str,
    ) -> BoxFuture<'a, Result<Updated>> {
        Box::pin(async move {
            let (ok, _, stderr) = self.run(project, &["pr", "update-branch", pr]).await?;
            if ok {
                return Ok(Updated::Done);
            }
            if stderr.to_lowercase().contains("conflict") {
                return Ok(Updated::Conflict);
            }
            bail!("gh pr update-branch failed: {}", stderr.trim());
        })
    }

    fn merge<'a>(
        &'a self,
        project: &'a Path,
        pr: &'a str,
        head: &'a str,
    ) -> BoxFuture<'a, Result<MergeSubmit>> {
        Box::pin(async move {
            let flag = self.merge_flag(project, pr).await?;
            let args = ["pr", "merge", pr, flag, "--match-head-commit", head];
            let (ok, _, stderr) = self.run(project, &args).await?;
            if ok {
                return Ok(MergeSubmit::Submitted);
            }
            if is_merge_already_in_progress_stderr(&stderr) {
                return Ok(MergeSubmit::AlreadyInProgress);
            }
            bail!("gh pr merge {flag} failed: {}", stderr.trim());
        })
    }

    fn commit_check_status<'a>(
        &'a self,
        project: &'a Path,
        pr_url: Option<&'a str>,
        sha: &'a str,
        check_name: &'a str,
    ) -> BoxFuture<'a, Result<Checks>> {
        Box::pin(async move {
            let (host, owner_repo) = match pr_url.and_then(repo_parts) {
                Some((host, owner, name)) => (Some(host.to_owned()), format!("{owner}/{name}")),
                None => (None, "{owner}/{repo}".to_owned()),
            };
            // Query paginated `check_name` runs first so idle scheduled `gate` runs on an
            // unchanged `main` HEAD can never push an earlier passing `image` check past page 1.
            let named_endpoint = format!(
                "repos/{owner_repo}/commits/{sha}/check-runs?check_name={check_name}&per_page=100"
            );
            let mut named_args: Vec<&str> = vec!["api", "--paginate", "--slurp"];
            if let Some(ref h) = host {
                named_args.push("--hostname");
                named_args.push(h);
            }
            named_args.push(&named_endpoint);
            let (ok, stdout, stderr) = self.run(project, &named_args).await?;
            if !ok {
                bail!("gh api {named_endpoint} failed: {}", stderr.trim());
            }
            let named_val: Value =
                serde_json::from_str(&stdout).context("gh api check-runs JSON")?;
            let named_status = parse_commit_check_runs(&named_val, check_name);
            if !matches!(named_status, Checks::Pending) {
                return Ok(named_status);
            }

            // When `check_name` is missing or skipped without any prior success, inspect all
            // check runs on the commit so an upstream job failure (e.g. `rust` failing before
            // `image` ran) still surfaces as `Checks::Failed`.
            let all_endpoint = format!("repos/{owner_repo}/commits/{sha}/check-runs?per_page=100");
            let mut all_args: Vec<&str> = vec!["api", "--paginate", "--slurp"];
            if let Some(ref h) = host {
                all_args.push("--hostname");
                all_args.push(h);
            }
            all_args.push(&all_endpoint);
            let (ok, stdout, stderr) = self.run(project, &all_args).await?;
            if !ok {
                bail!("gh api {all_endpoint} failed: {}", stderr.trim());
            }
            let all_val: Value = serde_json::from_str(&stdout).context("gh api check-runs JSON")?;
            Ok(parse_commit_check_runs(&all_val, check_name))
        })
    }

    fn recent_successful_workflow_shas<'a>(
        &'a self,
        project: &'a Path,
        pr_url: Option<&'a str>,
        workflow_file: &'a str,
        branch: &'a str,
    ) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let (host, owner_repo) = match pr_url.and_then(repo_parts) {
                Some((host, owner, name)) => (Some(host.to_owned()), format!("{owner}/{name}")),
                None => (None, "{owner}/{repo}".to_owned()),
            };
            let endpoint = format!(
                "repos/{owner_repo}/actions/workflows/{workflow_file}/runs?branch={branch}&status=success&per_page=10"
            );
            let mut args: Vec<&str> = vec!["api"];
            if let Some(ref h) = host {
                args.push("--hostname");
                args.push(h);
            }
            args.push(&endpoint);
            let (ok, stdout, stderr) = self.run(project, &args).await?;
            if !ok {
                bail!("gh api {endpoint} failed: {}", stderr.trim());
            }
            let value: Value =
                serde_json::from_str(&stdout).context("gh api workflow runs JSON")?;
            Ok(parse_workflow_run_shas(&value))
        })
    }

    fn find_open_pr_for_branch<'a>(
        &'a self,
        project: &'a Path,
        head_branch: &'a str,
    ) -> BoxFuture<'a, Result<Option<PullRequest>>> {
        Box::pin(async move {
            let head_branch = head_branch.trim();
            if head_branch.is_empty() {
                return Ok(None);
            }
            let args = [
                "pr",
                "list",
                "--head",
                head_branch,
                "--state",
                "open",
                "--limit",
                "1",
                "--json",
                VIEW_FIELDS,
            ];
            let (ok, stdout, stderr) = self.run(project, &args).await?;
            if !ok {
                bail!("gh pr list --head {head_branch} failed: {}", stderr.trim());
            }
            let value: Value = serde_json::from_str(&stdout).context("gh pr list JSON")?;
            parse_pull_request_list(&value)
        })
    }
}

/// Parses `gh pr list --json <VIEW_FIELDS>` JSON array, returning the first pull request if any.
pub fn parse_pull_request_list(value: &Value) -> Result<Option<PullRequest>> {
    let arr = value
        .as_array()
        .context("gh pr list JSON must be an array")?;
    let Some(first) = arr.first() else {
        return Ok(None);
    };
    parse_pull_request(first).map(Some)
}

/// Parses GitHub REST `GET /repos/{owner}/{repo}/actions/workflows/{file}/runs` JSON into
/// distinct lowercase 40-char `head_sha` values, newest first.
pub fn parse_workflow_run_shas(value: &Value) -> Vec<String> {
    let Some(runs) = value["workflow_runs"].as_array() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for run in runs {
        let Some(sha) = run["head_sha"].as_str() else {
            continue;
        };
        let lower = sha.to_ascii_lowercase();
        if lower.len() == 40
            && lower
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            && !out.contains(&lower)
        {
            out.push(lower);
        }
    }
    out
}

/// Whether a GitHub REST `check_runs` entry has reached a terminal state.
///
/// GitHub occasionally leaves a finished check run with `status: "in_progress"` (or
/// `"queued"`) even after recording a final `conclusion` (and `completed_at`). Treat a
/// check run as finished when `status == "completed"` or when `conclusion` is non-empty
/// and not a pending placeholder (`"pending"` / `"expected"`).
fn rest_check_run_finished(run: &Value) -> bool {
    if run["status"].as_str() == Some("completed") {
        return true;
    }
    !matches!(
        run["conclusion"]
            .as_str()
            .map(str::trim)
            .unwrap_or_default(),
        "" | "pending" | "expected"
    )
}

/// Parses GitHub REST `GET /repos/{owner}/{repo}/commits/{sha}/check-runs` JSON (either a
/// single page object or a `gh api --paginate --slurp` array of page objects) for the latest
/// attempt of `check_name` (case-insensitive).
///
/// Only `conclusion == "success"` returns `Checks::Passed` (never `neutral`, because a
/// skipped `image` job never published a container image). However, if the latest attempt of
/// `check_name` is `skipped` (for example, a later scheduled `gate` run skipping an unchanged
/// `main` HEAD) while an earlier completed attempt of `check_name` on the same immutable
/// commit already succeeded, returns `Checks::Passed`. When `check_name` is missing or
/// `skipped` with no prior success while another job on the same commit already failed (e.g.
/// `rust` or `docker` failed so `image` was skipped), returns `Checks::Failed`; when no other
/// job failed, returns `Checks::Pending`.
pub fn parse_commit_check_runs(value: &Value, check_name: &str) -> Checks {
    let runs: Vec<&Value> = if let Some(arr) = value["check_runs"].as_array() {
        arr.iter().collect()
    } else if let Some(pages) = value.as_array() {
        pages
            .iter()
            .filter_map(|p| p["check_runs"].as_array())
            .flat_map(|arr| arr.iter())
            .collect()
    } else {
        return Checks::Pending;
    };
    let latest_by_name = |target: &str| {
        runs.iter()
            .copied()
            .filter(|r| {
                r["name"]
                    .as_str()
                    .is_some_and(|n| n.eq_ignore_ascii_case(target))
            })
            .max_by_key(|r| r["id"].as_u64().unwrap_or(0))
    };
    let other_failed: Vec<String> = {
        let mut latest_other: BTreeMap<String, (u64, &Value)> = BTreeMap::new();
        for &run in &runs {
            let Some(name) = run["name"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            if name.eq_ignore_ascii_case(check_name) {
                continue;
            }
            let id = run["id"].as_u64().unwrap_or(0);
            let key = name.to_ascii_lowercase();
            match latest_other.get(&key) {
                Some((prev_id, _)) if *prev_id >= id => {}
                _ => {
                    latest_other.insert(key, (id, run));
                }
            }
        }
        latest_other
            .into_values()
            .filter_map(|(_, run)| {
                if !rest_check_run_finished(run) {
                    return None;
                }
                let conc = run["conclusion"]
                    .as_str()
                    .map(str::trim)
                    .unwrap_or_default();
                if matches!(
                    conc,
                    "failure" | "timed_out" | "cancelled" | "action_required" | "stale"
                ) {
                    let name = run["name"].as_str().unwrap_or("check");
                    Some(format!("{name} ({conc})"))
                } else {
                    None
                }
            })
            .collect()
    };

    let Some(run) = latest_by_name(check_name) else {
        if !other_failed.is_empty() {
            return Checks::Failed(other_failed);
        }
        return Checks::Pending;
    };
    if !rest_check_run_finished(run) {
        return Checks::Pending;
    }
    match run["conclusion"]
        .as_str()
        .map(str::trim)
        .unwrap_or_default()
    {
        "success" => Checks::Passed,
        "skipped" => {
            let previously_passed = runs.iter().any(|r| {
                r["name"]
                    .as_str()
                    .is_some_and(|n| n.eq_ignore_ascii_case(check_name))
                    && rest_check_run_finished(r)
                    && r["conclusion"].as_str().map(str::trim) == Some("success")
            });
            if previously_passed {
                Checks::Passed
            } else if !other_failed.is_empty() {
                let mut failed = vec![format!("{check_name} (skipped)")];
                failed.extend(other_failed);
                Checks::Failed(failed)
            } else {
                Checks::Pending
            }
        }
        other => Checks::Failed(vec![if other.is_empty() {
            check_name.to_owned()
        } else {
            format!("{check_name} ({other})")
        }]),
    }
}

/// Parses `ahead_by` from GitHub REST `GET /repos/{owner}/{repo}/compare/{head}...{base}`
/// JSON, failing closed when the field is missing or not a non-negative integer.
pub fn parse_compare_ahead_by(value: &Value) -> Result<u64> {
    value
        .as_object()
        .and_then(|obj| obj.get("ahead_by"))
        .and_then(Value::as_u64)
        .context("gh api compare response missing integer ahead_by")
}

/// `--merge` where the repository allows merge commits, else `--squash`, else `--rebase`.
pub fn merge_flag(repo: &Value) -> &'static str {
    if repo["mergeCommitAllowed"].as_bool().unwrap_or(true) {
        "--merge"
    } else if repo["squashMergeAllowed"].as_bool().unwrap_or(true) {
        "--squash"
    } else {
        "--rebase"
    }
}

/// `owner/repo` with its host, as `gh` takes a repository, from a pull request URL.
pub fn repo_of(pr: &str) -> Option<String> {
    let (host, owner, name) = repo_parts(pr)?;
    Some(format!("{host}/{owner}/{name}"))
}

/// `(host, owner, name)` from a pull request URL (`https://<host>/<owner>/<name>/pull/<number>`).
fn repo_parts(pr: &str) -> Option<(&str, &str, &str)> {
    let (repo, _) = pr.strip_prefix("https://")?.split_once("/pull/")?;
    let mut parts = repo.split('/');
    let host = parts.next().filter(|s| !s.is_empty())?;
    let owner = parts.next().filter(|s| !s.is_empty())?;
    let name = parts.next().filter(|s| !s.is_empty())?;
    parts.next().is_none().then_some((host, owner, name))
}

/// The pull request in `gh pr view --json` output with [`VIEW_FIELDS`].
pub fn parse_pull_request(value: &Value) -> Result<PullRequest> {
    let empty = BTreeSet::new();
    Ok(parse_pull_request_classified(value, &empty)?.0)
}

/// Parses `gh pr view --json <WATCH_VIEW_FIELDS>` output into a [`PrWatchSnapshot`].
pub fn parse_pr_watch_snapshot(value: &Value) -> Result<PrWatchSnapshot> {
    let pr = parse_pull_request(value)?;
    Ok(parse_pr_watch_extras(value, pr))
}

fn parse_pr_watch_extras(value: &Value, pr: PullRequest) -> PrWatchSnapshot {
    let reviews = value["reviews"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| {
            let author = &r["author"];
            let login = author["login"].as_str().unwrap_or_default().trim();
            if login.is_empty() {
                return None;
            }
            let author_is_bot = author["__typename"].as_str() == Some("Bot")
                || author["is_bot"].as_bool().unwrap_or(false)
                || author["type"].as_str() == Some("Bot");
            let state = r["state"].as_str().unwrap_or("COMMENTED").to_owned();
            let body = r["body"].as_str().unwrap_or_default().to_owned();
            let submitted_at = r["submittedAt"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let id = r["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    format!(
                        "review:{}:{}:{}",
                        login,
                        state,
                        submitted_at.as_deref().unwrap_or("")
                    )
                });
            Some(PrReviewItem {
                id,
                author_login: login.to_owned(),
                author_is_bot,
                state,
                body,
                submitted_at,
            })
        })
        .collect();

    let comments = value["comments"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let author = &c["author"];
            let login = author["login"].as_str().unwrap_or_default().trim();
            if login.is_empty() {
                return None;
            }
            let author_is_bot = author["__typename"].as_str() == Some("Bot")
                || author["is_bot"].as_bool().unwrap_or(false)
                || author["type"].as_str() == Some("Bot");
            let body = c["body"].as_str().unwrap_or_default().to_owned();
            let created_at = c["createdAt"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let id = c["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    format!("comment:{}:{}", login, created_at.as_deref().unwrap_or(""))
                });
            Some(PrCommentItem {
                id,
                author_login: login.to_owned(),
                author_is_bot,
                body,
                created_at,
            })
        })
        .collect();

    let head_commit = value["commits"]
        .as_array()
        .and_then(|arr| arr.last())
        .and_then(|c| {
            let oid = c["oid"].as_str().filter(|s| !s.is_empty())?.to_owned();
            let first_author = c["authors"].as_array().and_then(|a| a.first());
            let author_login = first_author
                .and_then(|a| a["login"].as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let author_name = first_author
                .and_then(|a| a["name"].as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let message_headline = c["messageHeadline"].as_str().unwrap_or_default().to_owned();
            let is_merge_commit = message_headline.starts_with("Merge branch '")
                || message_headline.starts_with("Merge remote-tracking branch '")
                || message_headline.starts_with("Merge pull request #")
                || author_login.as_deref() == Some("web-flow");
            Some(PrHeadCommit {
                oid,
                author_login,
                author_name,
                message_headline,
                is_merge_commit,
            })
        });

    PrWatchSnapshot {
        pr,
        reviews,
        comments,
        head_commit,
    }
}

/// The pull request in `gh pr view --json` output, resolving any GitHub Actions jobs in
/// `billing_skipped` against matching fallback checks on the same head commit (another
/// non-billing-skipped Actions check run with the same `(workflowName, name)`, or an
/// unambiguous non-Actions check named `<context>: <job>`).
pub fn parse_pull_request_with_billing_skipped(
    value: &Value,
    billing_skipped: &BTreeSet<String>,
) -> Result<PullRequest> {
    Ok(parse_pull_request_classified(value, billing_skipped)?.0)
}

fn parse_pull_request_classified(
    value: &Value,
    billing_skipped: &BTreeSet<String>,
) -> Result<(PullRequest, bool)> {
    let text = |field: &str| value[field].as_str().unwrap_or_default();
    let state = match text("state") {
        "OPEN" => PrState::Open,
        "MERGED" => PrState::Merged,
        "CLOSED" => PrState::Closed,
        other => bail!("gh pr view gave the state {other:?}"),
    };
    let draft = value["isDraft"].as_bool().unwrap_or(false);
    let mergeable = text("mergeable");
    let merge_state_status = text("mergeStateStatus");
    let merge_state = match (mergeable, merge_state_status) {
        ("CONFLICTING", _) | (_, "DIRTY") => MergeState::Conflict,
        (_, "BEHIND") => MergeState::Behind,
        // UNSTABLE: mergeable, with a check that is not required failing or pending; the
        // checks decide.
        (_, "CLEAN" | "HAS_HOOKS" | "UNSTABLE") if !draft => MergeState::Clean,
        // GitHub invalidates cached PR mergeability right after a push or base-branch merge
        // and transiently returns UNKNOWN while recomputing; distinguish from BLOCKED/Waits.
        (_, "UNKNOWN") | ("UNKNOWN", "") if !draft => MergeState::Unknown,
        _ => MergeState::Waits,
    };
    let draft_mergeable = draft && mergeable == "MERGEABLE" && merge_state_status == "DRAFT";
    let review_decision = match text("reviewDecision") {
        "APPROVED" => ReviewDecision::Approved,
        "REVIEW_REQUIRED" => ReviewDecision::ReviewRequired,
        "CHANGES_REQUESTED" => ReviewDecision::ChangesRequested,
        _ => ReviewDecision::None,
    };
    let pr_url = text("url");
    let pr_repo = repo_of(pr_url);
    let classified = classify_checks(
        &value["statusCheckRollup"],
        pr_repo.as_deref(),
        billing_skipped,
    );
    Ok((
        PullRequest {
            url: pr_url.to_owned(),
            state,
            draft,
            base_ref: text("baseRefName").to_owned(),
            head_ref: text("headRefName").to_owned(),
            head_oid: text("headRefOid").to_owned(),
            cross_repository: value["isCrossRepository"].as_bool().unwrap_or(false),
            merge_commit: value["mergeCommit"]["oid"].as_str().map(str::to_owned),
            merge_state,
            draft_mergeable,
            review_decision,
            checks: classified.checks,
            passed_checks: classified.passed_checks,
            billing_refused_checks: classified.billing_refused_checks,
        },
        classified.all_failed_are_actions_failures,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ClassifiedChecks {
    checks: Checks,
    passed_checks: Vec<String>,
    billing_refused_checks: Vec<String>,
    all_failed_are_actions_failures: bool,
}

/// `(run_id, job_id)` from a GitHub Actions job URL (`https://<repo>/actions/runs/<run>/job/<job>`).
/// When `pr_repo` (`<host>/<owner>/<name>`) is known, the URL must belong to that repository.
fn parse_actions_job_url<'a>(url: &'a str, pr_repo: Option<&str>) -> Option<(&'a str, &'a str)> {
    let after_runs = if let Some(repo) = pr_repo {
        let rest = url.strip_prefix("https://")?;
        let after_repo = rest.strip_prefix(repo)?;
        after_repo.strip_prefix("/actions/runs/")?
    } else {
        url.split_once("/actions/runs/")?.1
    };
    let (run_id, after_job) = after_runs.split_once("/job/")?;
    if run_id.is_empty() || !run_id.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let job_end = after_job.bytes().take_while(u8::is_ascii_digit).count();
    if job_end == 0 {
        return None;
    }
    let job_id = &after_job[..job_end];
    if let Some(next) = after_job.as_bytes().get(job_end)
        && !matches!(next, b'/' | b'?' | b'#')
    {
        return None;
    }
    Some((run_id, job_id))
}

/// `(run_id, job_id)` when `check` is a GitHub Actions `CheckRun` for `pr_repo`.
fn actions_run_and_job<'a>(check: &'a Value, pr_repo: Option<&str>) -> Option<(&'a str, &'a str)> {
    if check["__typename"].as_str() != Some("CheckRun") {
        return None;
    }
    if check["workflowName"]
        .as_str()
        .unwrap_or_default()
        .is_empty()
    {
        return None;
    }
    parse_actions_job_url(check["detailsUrl"].as_str()?, pr_repo)
}

/// The Actions job id when `check` is a GitHub Actions `CheckRun` for `pr_repo`.
fn actions_job<'a>(check: &'a Value, pr_repo: Option<&str>) -> Option<&'a str> {
    actions_run_and_job(check, pr_repo).map(|(_, job)| job)
}

/// Within one Actions workflow run (which a re-run reuses), keeps only the latest attempt of
/// each job; all other checks are preserved.
fn latest_checks<'a>(rollup: &'a [Value], pr_repo: Option<&str>) -> Vec<&'a Value> {
    type AttemptKey<'b> = (&'b str, &'b str, &'b str);
    type AttemptOrder<'b> = (&'b str, u64);

    fn attempt_order<'a>(check: &'a Value, job_id: &str) -> AttemptOrder<'a> {
        let ts = match check["startedAt"].as_str() {
            Some(ts) if !ts.is_empty() && !ts.starts_with("0001-") => ts,
            // An unstarted non-completed re-run attempt sorts after started attempts; a
            // completed run without a valid start timestamp sorts before started attempts.
            _ if !check_run_finished(check) => "9999",
            _ => "",
        };
        (ts, job_id.parse::<u64>().unwrap_or(0))
    }
    let mut kept: Vec<&Value> = Vec::with_capacity(rollup.len());
    let mut positions: BTreeMap<AttemptKey<'a>, (usize, AttemptOrder<'a>)> = BTreeMap::new();
    for check in rollup {
        if let Some((run_id, job_id)) = actions_run_and_job(check, pr_repo) {
            let key = (
                run_id,
                check["workflowName"].as_str().unwrap_or_default(),
                check["name"].as_str().unwrap_or_default(),
            );
            let order = attempt_order(check, job_id);
            if let Some(entry) = positions.get_mut(&key) {
                if order >= entry.1 {
                    kept[entry.0] = check;
                    entry.1 = order;
                }
                continue;
            }
            positions.insert(key, (kept.len(), order));
        }
        kept.push(check);
    }
    kept
}

/// Whether `other` is a non-billing-skipped GitHub Actions `CheckRun` for `pr_repo` with
/// the same non-empty `(workflowName, name)` as a billing-skipped Actions job.
fn is_actions_fallback_for(
    other: &Value,
    workflow_name: &str,
    job_name: &str,
    pr_repo: Option<&str>,
    billing_skipped: &BTreeSet<String>,
) -> bool {
    if workflow_name.is_empty() || job_name.is_empty() || other["state"].as_str().is_some() {
        return false;
    }
    let Some(other_job) = actions_job(other, pr_repo) else {
        return false;
    };
    if billing_skipped.contains(other_job) {
        return false;
    }
    other["workflowName"].as_str() == Some(workflow_name)
        && other["name"].as_str() == Some(job_name)
}

/// Whether `other` is a non-Actions fallback check named `<context>: <job_name>`.
fn is_fallback_for(other: &Value, job_name: &str, pr_repo: Option<&str>) -> bool {
    if job_name.is_empty() || actions_job(other, pr_repo).is_some() {
        return false;
    }
    let other_name = other["context"]
        .as_str()
        .or_else(|| other["name"].as_str())
        .unwrap_or_default();
    let Some((context, fallback_job)) = other_name.split_once(": ") else {
        return false;
    };
    !context.is_empty() && fallback_job == job_name
}

/// Whether a GraphQL `CheckRun` has reached a terminal state.
///
/// GitHub occasionally leaves a finished check run with `status: "IN_PROGRESS"` (or
/// `"QUEUED"`) even after recording a final `conclusion` (and `completedAt`). Treat a
/// check run as finished when `status == "COMPLETED"` or when `conclusion` is non-empty
/// and not a pending placeholder (`"PENDING"` / `"EXPECTED"`).
fn check_run_finished(check: &Value) -> bool {
    if check["status"].as_str() == Some("COMPLETED") {
        return true;
    }
    !matches!(
        check["conclusion"]
            .as_str()
            .map(str::trim)
            .unwrap_or_default(),
        "" | "PENDING" | "EXPECTED"
    )
}

fn check_passed(check: &Value) -> bool {
    match check["state"].as_str() {
        Some(state) => state == "SUCCESS",
        None => {
            check_run_finished(check)
                && check["conclusion"].as_str().map(str::trim) == Some("SUCCESS")
        }
    }
}

fn check_running(check: &Value) -> bool {
    match check["state"].as_str() {
        Some(state) => matches!(state, "PENDING" | "EXPECTED" | ""),
        None => {
            !check_run_finished(check)
                || matches!(
                    check["conclusion"]
                        .as_str()
                        .map(str::trim)
                        .unwrap_or_default(),
                    "PENDING" | "EXPECTED" | ""
                )
        }
    }
}

/// The check-run ids in `FAILED_RUNS_QUERY` output that GitHub never started for billing:
/// a `FAILURE` check run of the `github-actions` app with zero steps and all annotations on
/// path `.github`, containing exactly one `FAILURE` billing-refusal annotation and only
/// `NOTICE` annotations besides.
pub fn parse_billing_skipped_jobs(graphql: &Value) -> BTreeSet<String> {
    let mut skipped = BTreeSet::new();
    let Some(suites) = graphql["data"]["repository"]["object"]["checkSuites"]["nodes"].as_array()
    else {
        return skipped;
    };
    for suite in suites {
        if suite["app"]["slug"].as_str() != Some("github-actions") {
            continue;
        }
        let Some(runs) = suite["checkRuns"]["nodes"].as_array() else {
            continue;
        };
        for run in runs {
            if run["steps"]["totalCount"].as_u64() != Some(0) {
                continue;
            }
            let Some(annotations) = run["annotations"]["nodes"].as_array() else {
                continue;
            };
            if run["annotations"]["totalCount"].as_u64() != Some(annotations.len() as u64) {
                continue;
            }
            if !annotations
                .iter()
                .all(|ann| ann["path"].as_str() == Some(".github"))
            {
                continue;
            }
            let mut billing_failures = 0usize;
            let mut all_billing_or_notice = true;
            for ann in annotations {
                let level = ann["annotationLevel"].as_str();
                let is_billing = level == Some("FAILURE")
                    && ann["message"].as_str().is_some_and(|msg| {
                        BILLING_ANNOTATION_PREFIXES
                            .iter()
                            .any(|prefix| msg.starts_with(prefix))
                    });
                if is_billing {
                    billing_failures += 1;
                } else if level != Some("NOTICE") {
                    all_billing_or_notice = false;
                    break;
                }
            }
            if billing_failures != 1 || !all_billing_or_notice {
                continue;
            }
            let id = run["databaseId"]
                .as_u64()
                .map(|n| n.to_string())
                .or_else(|| {
                    run["databaseId"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                });
            if let Some(id) = id {
                skipped.insert(id);
            }
        }
    }
    skipped
}

/// The checks in `statusCheckRollup`: check runs (`status`, `conclusion`) and commit
/// statuses (`state`). Billing-skipped Actions jobs in `billing_skipped` pass when another
/// non-billing-skipped Actions check run for `pr_repo` with the same `(workflowName, name)`
/// passed, or when an unambiguous non-Actions check named `<context>: <job>` passed on the
/// same head commit; they wait while one is pending, and fail otherwise.
fn classify_checks(
    rollup: &Value,
    pr_repo: Option<&str>,
    billing_skipped: &BTreeSet<String>,
) -> ClassifiedChecks {
    let checks = latest_checks(rollup.as_array().map(Vec::as_slice).unwrap_or(&[]), pr_repo);
    let is_skipped = |check: &Value| -> bool {
        check["state"].as_str().is_none()
            && check_run_finished(check)
            && check["conclusion"].as_str().map(str::trim) == Some("FAILURE")
            && actions_job(check, pr_repo).is_some_and(|job| billing_skipped.contains(job))
    };
    let mut workflows_of: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for check in checks.iter().copied().filter(|c| is_skipped(c)) {
        if let Some(name) = check["name"].as_str().filter(|s| !s.is_empty()) {
            workflows_of
                .entry(name)
                .or_default()
                .insert(check["workflowName"].as_str().unwrap_or_default());
        }
    }
    let mut failed = Vec::new();
    let mut passed_checks = Vec::new();
    let mut billing_refused_checks = Vec::new();
    let mut actions_failed = 0usize;
    let mut has_non_billing_failure = false;
    let mut pending = false;
    for &check in &checks {
        let name = check["name"]
            .as_str()
            .or_else(|| check["context"].as_str())
            .unwrap_or("a check");
        if let Some(state) = check["state"].as_str() {
            match state {
                "SUCCESS" => {
                    if !passed_checks.iter().any(|existing| existing == name) {
                        passed_checks.push(name.to_owned());
                    }
                }
                "NEUTRAL" | "SKIPPED" => {}
                "PENDING" | "EXPECTED" | "" => pending = true,
                _ => {
                    failed.push(name.to_owned());
                    has_non_billing_failure = true;
                }
            }
            continue;
        }
        if !check_run_finished(check) {
            pending = true;
            continue;
        }
        if is_skipped(check) {
            if !billing_refused_checks
                .iter()
                .any(|existing| existing == name)
            {
                billing_refused_checks.push(name.to_owned());
            }
            let Some(job_name) = check["name"].as_str().filter(|s| !s.is_empty()) else {
                failed.push(name.to_owned());
                continue;
            };
            let workflow_name = check["workflowName"].as_str().unwrap_or_default();
            let ambiguous = workflows_of
                .get(job_name)
                .is_some_and(|workflows| workflows.len() > 1);
            let matches_fallback = |other: &Value| {
                is_actions_fallback_for(other, workflow_name, job_name, pr_repo, billing_skipped)
                    || (!ambiguous && is_fallback_for(other, job_name, pr_repo))
            };
            let passed = checks
                .iter()
                .copied()
                .any(|other| matches_fallback(other) && check_passed(other));
            let running = checks
                .iter()
                .copied()
                .any(|other| matches_fallback(other) && check_running(other));
            if passed {
                continue;
            }
            if running {
                pending = true;
            } else {
                failed.push(name.to_owned());
            }
            continue;
        }
        let outcome = check["conclusion"]
            .as_str()
            .map(str::trim)
            .unwrap_or_default();
        match outcome {
            "SUCCESS" => {
                if !passed_checks.iter().any(|existing| existing == name) {
                    passed_checks.push(name.to_owned());
                }
            }
            "NEUTRAL" | "SKIPPED" => {}
            "PENDING" | "EXPECTED" | "" => pending = true,
            _ => {
                failed.push(name.to_owned());
                has_non_billing_failure = true;
                if outcome == "FAILURE" && actions_job(check, pr_repo).is_some() {
                    actions_failed += 1;
                }
            }
        }
    }
    if has_non_billing_failure {
        billing_refused_checks.clear();
    }
    let all_failed_are_actions_failures = !failed.is_empty() && failed.len() == actions_failed;
    let checks = if !failed.is_empty() {
        Checks::Failed(failed)
    } else if pending {
        Checks::Pending
    } else {
        Checks::Passed
    };
    ClassifiedChecks {
        checks,
        passed_checks,
        billing_refused_checks,
        all_failed_are_actions_failures,
    }
}

/// The last pull request URL in `text` (`https://<host>/<owner>/<repo>/pull/<number>`).
pub fn pull_request_url(text: &str) -> Option<String> {
    pull_request_url_in(text, &[])
}

/// The last pull request URL in `text` belonging to one of `repos` (or any repository when
/// `repos` is empty).
pub fn pull_request_url_in(text: &str, repos: &[String]) -> Option<String> {
    pull_request_urls_in(text, repos).pop()
}

/// Every pull request URL in `text` belonging to one of `repos` (or any repository when
/// `repos` is empty), in order of appearance.
pub fn pull_request_urls_in(text: &str, repos: &[String]) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("https://") {
        let from = &rest[at..];
        let end = from
            .find(|c: char| !(c.is_ascii_alphanumeric() || "/:.-_~%".contains(c)))
            .unwrap_or(from.len());
        let url = &from[..end];
        if let Some((repo, number)) = url["https://".len()..].split_once("/pull/") {
            let digits: String = number.chars().take_while(char::is_ascii_digit).collect();
            let known = repos.is_empty() || repos.iter().any(|k| k.eq_ignore_ascii_case(repo));
            if repo.split('/').count() == 3 && !digits.is_empty() && known {
                found.push(format!("https://{repo}/pull/{digits}"));
            }
        }
        rest = &from[end.max("https://".len())..];
    }
    found
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn view(extra: Value) -> Value {
        let mut value = json!({
            "url": "https://github.com/o/r/pull/7",
            "state": "OPEN",
            "isDraft": false,
            "baseRefName": "main",
            "headRefName": "task/factory-7",
            "headRefOid": "abc123",
            "mergeCommit": null,
            "mergeStateStatus": "CLEAN",
            "mergeable": "MERGEABLE",
            "statusCheckRollup": [],
        });
        for (key, v) in extra.as_object().unwrap() {
            value[key] = v.clone();
        }
        value
    }

    #[test]
    fn a_pull_request_reads_its_state_head_and_merge_commit() {
        let pr = parse_pull_request(&view(json!({}))).unwrap();
        assert_eq!(pr.url, "https://github.com/o/r/pull/7");
        assert_eq!(pr.state, PrState::Open);
        assert_eq!(pr.base_ref, "main");
        assert_eq!(pr.head_ref, "task/factory-7");
        assert_eq!(pr.head_oid, "abc123");
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Passed);
        assert_eq!(pr.merge_commit, None);

        let merged = parse_pull_request(&view(json!({
            "state": "MERGED", "baseRefName": "fork",
            "mergeCommit": {"oid": "def456"}, "mergeStateStatus": "UNKNOWN",
        })))
        .unwrap();
        assert_eq!(merged.state, PrState::Merged);
        assert_eq!(merged.base_ref, "fork");
        assert_eq!(merged.merge_commit.as_deref(), Some("def456"));

        assert!(parse_pull_request(&view(json!({"state": "ODD"}))).is_err());
    }

    #[test]
    fn the_merge_state_says_what_holds_the_merge() {
        let state = |extra| parse_pull_request(&view(extra)).unwrap().merge_state;
        assert_eq!(
            state(json!({"mergeStateStatus": "BEHIND"})),
            MergeState::Behind
        );
        assert_eq!(
            state(json!({"mergeStateStatus": "DIRTY"})),
            MergeState::Conflict
        );
        assert_eq!(
            state(json!({"mergeable": "CONFLICTING", "mergeStateStatus": "BEHIND"})),
            MergeState::Conflict
        );
        assert_eq!(
            state(json!({"mergeable": "CONFLICTING", "mergeStateStatus": "UNKNOWN"})),
            MergeState::Conflict
        );
        assert_eq!(
            state(json!({"mergeable": "UNKNOWN", "mergeStateStatus": "DIRTY"})),
            MergeState::Conflict
        );
        assert_eq!(
            state(
                json!({"isDraft": true, "mergeable": "CONFLICTING", "mergeStateStatus": "DRAFT"})
            ),
            MergeState::Conflict
        );
        assert_eq!(
            state(json!({"mergeStateStatus": "BLOCKED"})),
            MergeState::Waits
        );
        assert_eq!(
            state(json!({"mergeable": "UNKNOWN", "mergeStateStatus": "BLOCKED"})),
            MergeState::Waits
        );
        assert_eq!(
            state(json!({"mergeStateStatus": "UNKNOWN"})),
            MergeState::Unknown
        );
        assert_eq!(
            state(json!({"mergeable": "UNKNOWN", "mergeStateStatus": "UNKNOWN"})),
            MergeState::Unknown
        );
        assert_eq!(
            state(json!({"mergeable": "UNKNOWN", "mergeStateStatus": ""})),
            MergeState::Unknown
        );
        assert_eq!(
            state(json!({"isDraft": true, "mergeable": "UNKNOWN", "mergeStateStatus": "UNKNOWN"})),
            MergeState::Waits
        );
        assert_eq!(
            state(json!({"isDraft": true, "mergeable": "MERGEABLE", "mergeStateStatus": "DRAFT"})),
            MergeState::Waits
        );
        assert_eq!(state(json!({"isDraft": true})), MergeState::Waits);
        assert_eq!(
            state(json!({"mergeStateStatus": "UNSTABLE"})),
            MergeState::Clean
        );

        let draft_mergeable = |extra| parse_pull_request(&view(extra)).unwrap().draft_mergeable;
        assert!(draft_mergeable(json!({
            "isDraft": true,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "DRAFT"
        })));
        assert!(!draft_mergeable(json!({
            "isDraft": true,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "BLOCKED"
        })));
        assert!(!draft_mergeable(json!({
            "isDraft": true,
            "mergeable": "UNKNOWN",
            "mergeStateStatus": "DRAFT"
        })));
        assert!(!draft_mergeable(json!({
            "isDraft": false,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "CLEAN"
        })));
    }

    #[test]
    fn review_decision_is_parsed_from_gh_json() {
        let decision = |extra| parse_pull_request(&view(extra)).unwrap().review_decision;
        assert_eq!(decision(json!({})), ReviewDecision::None);
        assert_eq!(
            decision(json!({"reviewDecision": ""})),
            ReviewDecision::None
        );
        assert_eq!(
            decision(json!({"reviewDecision": null})),
            ReviewDecision::None
        );
        assert_eq!(
            decision(json!({"reviewDecision": "APPROVED"})),
            ReviewDecision::Approved
        );
        assert_eq!(
            decision(json!({"reviewDecision": "REVIEW_REQUIRED"})),
            ReviewDecision::ReviewRequired
        );
        assert_eq!(
            decision(json!({"reviewDecision": "CHANGES_REQUESTED"})),
            ReviewDecision::ChangesRequested
        );
    }

    #[test]
    fn checks_pass_only_when_each_ended_well() {
        let checks = |rollup| {
            parse_pull_request(&view(json!({"statusCheckRollup": rollup})))
                .unwrap()
                .checks
        };
        assert_eq!(
            checks(json!([
                {"__typename": "CheckRun", "name": "rust", "status": "COMPLETED", "conclusion": "SUCCESS"},
                {"__typename": "CheckRun", "name": "web", "status": "COMPLETED", "conclusion": "SKIPPED"},
                {"__typename": "StatusContext", "context": "deploy", "state": "SUCCESS"},
            ])),
            Checks::Passed
        );
        assert_eq!(
            checks(json!([
                {"__typename": "CheckRun", "name": "rust", "status": "IN_PROGRESS", "conclusion": ""},
                {"__typename": "CheckRun", "name": "web", "status": "COMPLETED", "conclusion": "SUCCESS"},
            ])),
            Checks::Pending
        );
        assert_eq!(
            checks(
                json!([{"__typename": "StatusContext", "context": "deploy", "state": "PENDING"}])
            ),
            Checks::Pending
        );
        assert_eq!(
            checks(json!([
                {"__typename": "CheckRun", "name": "rust", "status": "COMPLETED", "conclusion": "FAILURE"},
                {"__typename": "CheckRun", "name": "web", "status": "QUEUED"},
                {"__typename": "StatusContext", "context": "deploy", "state": "ERROR"},
            ])),
            Checks::Failed(vec!["rust".into(), "deploy".into()])
        );
    }

    #[test]
    fn stuck_non_completed_check_runs_with_final_conclusions_are_classified_by_conclusion() {
        let pr = parse_pull_request(&view(json!({
            "statusCheckRollup": [
                {
                    "__typename": "CheckRun",
                    "name": "rust-controllers",
                    "workflowName": "Infrastructure checks",
                    "status": "IN_PROGRESS",
                    "conclusion": "SUCCESS",
                    "startedAt": "2027-01-01T12:02:49Z",
                    "completedAt": "2027-01-01T12:02:56Z",
                    "detailsUrl": "https://github.com/o/r/actions/runs/53135676374/job/164541843271",
                },
                {
                    "__typename": "CheckRun",
                    "name": "validate",
                    "workflowName": "Infrastructure checks",
                    "status": "COMPLETED",
                    "conclusion": "SUCCESS",
                    "startedAt": "2027-01-01T12:02:49Z",
                    "completedAt": "2027-01-01T12:06:38Z",
                    "detailsUrl": "https://github.com/o/r/actions/runs/53135676374/job/164541843061",
                },
            ]
        })))
        .unwrap();
        assert_eq!(pr.checks, Checks::Passed);
        assert_eq!(
            pr.passed_checks,
            vec!["rust-controllers".to_owned(), "validate".to_owned()]
        );

        // Non-COMPLETED with FAILURE fails (and still participates in billing-skipped fallback).
        let stuck_fail_rollup = json!([
            {
                "__typename": "CheckRun",
                "name": "rust-controllers",
                "workflowName": "Infrastructure checks",
                "status": "IN_PROGRESS",
                "conclusion": "FAILURE",
                "completedAt": "2027-01-01T12:02:56Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/10/job/101",
            },
            {
                "__typename": "CheckRun",
                "name": "CircleCI: rust-controllers",
                "status": "IN_PROGRESS",
                "conclusion": "SUCCESS",
                "completedAt": "2027-01-01T12:04:00Z",
                "detailsUrl": "https://app.circleci.com/pipelines/1",
            },
        ]);
        let (unwaived, all_actions) = parse_pull_request_classified(
            &view(json!({"statusCheckRollup": stuck_fail_rollup})),
            &BTreeSet::new(),
        )
        .unwrap();
        assert_eq!(
            unwaived.checks,
            Checks::Failed(vec!["rust-controllers".into()])
        );
        assert!(all_actions);

        let skipped: BTreeSet<String> = ["101".into()].into_iter().collect();
        let waived = parse_pull_request_with_billing_skipped(
            &view(json!({"statusCheckRollup": stuck_fail_rollup})),
            &skipped,
        )
        .unwrap();
        assert_eq!(waived.checks, Checks::Passed);

        // Non-COMPLETED with SKIPPED/NEUTRAL does not block a passing PR.
        let stuck_skipped = parse_pull_request(&view(json!({
            "statusCheckRollup": [
                {"__typename": "CheckRun", "name": "rust", "status": "COMPLETED", "conclusion": "SUCCESS"},
                {"__typename": "CheckRun", "name": "optional", "status": "IN_PROGRESS", "conclusion": "SKIPPED"},
                {"__typename": "CheckRun", "name": "info", "status": "QUEUED", "conclusion": "NEUTRAL"},
            ]
        })))
        .unwrap();
        assert_eq!(stuck_skipped.checks, Checks::Passed);

        // Non-COMPLETED with null, empty, whitespace, or PENDING/EXPECTED stays Pending.
        for bad_conclusion in [
            json!(null),
            json!(""),
            json!("   "),
            json!("PENDING"),
            json!("EXPECTED"),
        ] {
            let pending = parse_pull_request(&view(json!({
                "statusCheckRollup": [
                    {"__typename": "CheckRun", "name": "rust", "status": "IN_PROGRESS", "conclusion": bad_conclusion},
                ]
            })))
            .unwrap();
            assert_eq!(pending.checks, Checks::Pending);
        }

        // check_passed / check_running agree on stuck IN_PROGRESS CheckRuns.
        let stuck_pass = json!({
            "__typename": "CheckRun",
            "name": "rust-controllers",
            "status": "IN_PROGRESS",
            "conclusion": "SUCCESS",
            "completedAt": "2027-01-01T12:02:56Z",
        });
        assert!(check_passed(&stuck_pass));
        assert!(!check_running(&stuck_pass));

        let stuck_fail = json!({
            "__typename": "CheckRun",
            "name": "rust-controllers",
            "status": "IN_PROGRESS",
            "conclusion": "FAILURE",
            "completedAt": "2027-01-01T12:02:56Z",
        });
        assert!(!check_passed(&stuck_fail));
        assert!(!check_running(&stuck_fail));

        let truly_running = json!({
            "__typename": "CheckRun",
            "name": "rust-controllers",
            "status": "IN_PROGRESS",
            "conclusion": "",
        });
        assert!(!check_passed(&truly_running));
        assert!(check_running(&truly_running));

        // Stuck non-COMPLETED attempt without a valid startedAt still yields to a later started attempt.
        let rerun_over_stuck = json!([
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "IN_PROGRESS",
                "conclusion": "FAILURE",
                "startedAt": "0001-01-01T00:00:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/58/job/801",
            },
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "startedAt": "2027-01-01T12:05:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/58/job/802",
            },
        ]);
        assert_eq!(
            parse_pull_request(&view(json!({"statusCheckRollup": rerun_over_stuck})))
                .unwrap()
                .checks,
            Checks::Passed
        );
    }

    #[test]
    fn the_merge_method_is_the_first_the_repository_allows() {
        assert_eq!(merge_flag(&json!({"mergeCommitAllowed": true})), "--merge");
        assert_eq!(
            merge_flag(&json!({"mergeCommitAllowed": false, "squashMergeAllowed": true})),
            "--squash"
        );
        assert_eq!(
            merge_flag(&json!({
                "mergeCommitAllowed": false, "squashMergeAllowed": false, "rebaseMergeAllowed": true,
            })),
            "--rebase"
        );
    }

    #[test]
    fn the_last_pull_request_url_in_a_text_is_found() {
        assert_eq!(
            pull_request_url("note: parked, PR https://github.com/o/r/pull/12."),
            Some("https://github.com/o/r/pull/12".to_owned())
        );
        assert_eq!(
            pull_request_url(
                "see https://github.com/o/r/pull/3 and (https://github.com/o/r/pull/45/files)"
            ),
            Some("https://github.com/o/r/pull/45".to_owned())
        );
        assert_eq!(pull_request_url("https://github.com/o/r/issues/3"), None);
        assert_eq!(pull_request_url("https://github.com/o/pull/3"), None);
        assert_eq!(pull_request_url("PR #12"), None);
        assert_eq!(
            repo_of("https://github.com/o/r/pull/12").as_deref(),
            Some("github.com/o/r")
        );
        assert_eq!(
            pull_request_urls_in(
                "see https://github.com/o/r/pull/3, https://github.com/o/other/pull/9, and https://github.com/o/r/pull/45/files",
                &["github.com/o/r".to_owned()],
            ),
            vec![
                "https://github.com/o/r/pull/3".to_owned(),
                "https://github.com/o/r/pull/45".to_owned(),
            ]
        );
    }

    fn actions_check(workflow: &str, name: &str, run: u64, job: u64, conclusion: &str) -> Value {
        json!({
            "__typename": "CheckRun",
            "workflowName": workflow,
            "name": name,
            "status": "COMPLETED",
            "conclusion": conclusion,
            "startedAt": "2026-11-24T04:59:42Z",
            "detailsUrl": format!("https://github.com/o/r/actions/runs/{run}/job/{job}"),
        })
    }

    #[test]
    fn billing_skipped_actions_checks_pass_with_matching_circleci_fallback() {
        let pr_json = view(json!({
            "mergeStateStatus": "UNSTABLE",
            "statusCheckRollup": [
                actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
            ],
        }));
        // Without billing-refusal proof, the failed Actions checks stay failed.
        assert_eq!(
            parse_pull_request(&pr_json).unwrap().checks,
            Checks::Failed(vec!["rust-controllers".into(), "validate".into()])
        );
        let skipped: BTreeSet<String> = ["101".into(), "102".into()].into_iter().collect();
        let pr = parse_pull_request_with_billing_skipped(&pr_json, &skipped).unwrap();
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Passed);
    }

    #[test]
    fn latest_attempt_within_one_actions_workflow_run_wins() {
        let rollup = json!([
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "startedAt": "2026-11-24T04:00:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/55/job/501",
            },
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "startedAt": "2026-11-24T04:10:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/55/job/502",
            },
        ]);
        let pr = parse_pull_request(&view(json!({"statusCheckRollup": rollup}))).unwrap();
        assert_eq!(pr.checks, Checks::Passed);

        // Completed attempt with zero/missing startedAt loses to a later started attempt,
        // and ties on startedAt are broken by the higher job id regardless of array order.
        let unstarted_completed_then_rerun = json!([
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "startedAt": "0001-01-01T00:00:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/56/job/601",
            },
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "startedAt": "2026-11-24T05:00:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/56/job/602",
            },
        ]);
        assert_eq!(
            parse_pull_request(&view(
                json!({"statusCheckRollup": unstarted_completed_then_rerun})
            ))
            .unwrap()
            .checks,
            Checks::Passed
        );

        let reverse_tie = json!([
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "SUCCESS",
                "startedAt": "2026-11-24T05:00:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/57/job/702",
            },
            {
                "__typename": "CheckRun",
                "workflowName": "CI",
                "name": "rust",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "startedAt": "2026-11-24T05:00:00Z",
                "detailsUrl": "https://github.com/o/r/actions/runs/57/job/701",
            },
        ]);
        assert_eq!(
            parse_pull_request(&view(json!({"statusCheckRollup": reverse_tie})))
                .unwrap()
                .checks,
            Checks::Passed
        );
    }

    #[test]
    fn fallback_matching_guards_colons_non_actions_check_runs_and_repo_scope() {
        let skipped: BTreeSet<String> = ["101".into(), "102".into()].into_iter().collect();

        // "ci/circleci: rust: validate" matches "rust: validate", not "validate".
        let colon_mismatch = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("CI", "rust: validate", 10, 101, "FAILURE"),
                    actions_check("CI", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust: validate", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(
            colon_mismatch.checks,
            Checks::Failed(vec!["validate".into()])
        );

        // Non-Actions CheckRun fallback passing, or COMPLETED with empty conclusion (pending race).
        let checkrun_fallback = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("CI", "validate", 10, 101, "FAILURE"),
                    {
                        "__typename": "CheckRun",
                        "name": "CircleCI: validate",
                        "status": "COMPLETED",
                        "conclusion": "SUCCESS",
                        "detailsUrl": "https://app.circleci.com/pipelines/1",
                    },
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(checkrun_fallback.checks, Checks::Passed);

        let checkrun_pending_race = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("CI", "validate", 10, 101, "FAILURE"),
                    {
                        "__typename": "CheckRun",
                        "name": "CircleCI: validate",
                        "status": "COMPLETED",
                        "conclusion": "",
                        "detailsUrl": "https://app.circleci.com/pipelines/1",
                    },
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(checkrun_pending_race.checks, Checks::Pending);

        // Spoofed detailsUrl from another repo or empty workflowName is not waived.
        let spoofed_repo = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    {
                        "__typename": "CheckRun",
                        "workflowName": "CI",
                        "name": "validate",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "detailsUrl": "https://github.com/other/repo/actions/runs/10/job/101",
                    },
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(spoofed_repo.checks, Checks::Failed(vec!["validate".into()]));

        let empty_workflow = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    {
                        "__typename": "CheckRun",
                        "workflowName": "",
                        "name": "validate",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "detailsUrl": "https://github.com/o/r/actions/runs/10/job/101",
                    },
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(
            empty_workflow.checks,
            Checks::Failed(vec!["validate".into()])
        );
    }

    #[test]
    fn billing_skipped_actions_checks_wait_while_fallback_runs_and_fail_without_one() {
        let skipped: BTreeSet<String> = ["101".into(), "102".into()].into_iter().collect();
        // Pending fallback -> Pending.
        let pending = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "PENDING"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(pending.checks, Checks::Pending);

        // Missing fallback -> Failed.
        let missing = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(missing.checks, Checks::Failed(vec!["validate".into()]));

        // Real Actions failure (id not in billing_skipped) stays Failed even with a CircleCI status.
        let real_failure = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 999, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(
            real_failure.checks,
            Checks::Failed(vec!["rust-controllers".into()])
        );

        // Ambiguous job name skipped across two workflows stays Failed.
        let ambiguous_skipped: BTreeSet<String> =
            ["101".into(), "201".into()].into_iter().collect();
        let ambiguous = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Workflow A", "validate", 10, 101, "FAILURE"),
                    actions_check("Workflow B", "validate", 11, 201, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            })),
            &ambiguous_skipped,
        )
        .unwrap();
        assert_eq!(
            ambiguous.checks,
            Checks::Failed(vec!["validate".into(), "validate".into()])
        );
    }

    #[test]
    fn billing_skipped_actions_checks_accept_same_workflow_actions_fallback() {
        let skipped: BTreeSet<String> = ["101".into(), "102".into()].into_iter().collect();

        // Passing same-(workflowName, name) Actions CheckRuns (e.g. workflow_dispatch fallback) -> Passed + Clean.
        let passed = parse_pull_request_with_billing_skipped(
            &view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    actions_check("Infrastructure checks", "rust-controllers", 11, 201, "SUCCESS"),
                    actions_check("Infrastructure checks", "validate", 11, 202, "SUCCESS"),
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(passed.merge_state, MergeState::Clean);
        assert_eq!(passed.checks, Checks::Passed);
        assert_eq!(passed.passed_checks, vec!["rust-controllers", "validate"]);

        // Pending / in-progress same-(workflowName, name) Actions CheckRun -> Pending.
        let in_progress = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    actions_check("Infrastructure checks", "rust-controllers", 11, 201, "SUCCESS"),
                    {
                        "__typename": "CheckRun",
                        "workflowName": "Infrastructure checks",
                        "name": "validate",
                        "status": "IN_PROGRESS",
                        "conclusion": null,
                        "startedAt": "2026-11-24T05:05:00Z",
                        "detailsUrl": "https://github.com/o/r/actions/runs/11/job/202",
                    },
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(in_progress.checks, Checks::Pending);

        // Queued (unstarted) same-(workflowName, name) Actions CheckRun -> Pending.
        let queued = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {
                        "__typename": "CheckRun",
                        "workflowName": "Infrastructure checks",
                        "name": "validate",
                        "status": "QUEUED",
                        "conclusion": null,
                        "detailsUrl": "https://github.com/o/r/actions/runs/11/job/202",
                    },
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(queued.checks, Checks::Pending);

        // Failed, SKIPPED, and NEUTRAL same-(workflowName, name) Actions CheckRuns do not satisfy.
        for (conclusion, expected) in [
            ("FAILURE", vec!["validate".into(), "validate".into()]),
            ("SKIPPED", vec!["validate".into()]),
            ("NEUTRAL", vec!["validate".into()]),
        ] {
            let res = parse_pull_request_with_billing_skipped(
                &view(json!({
                    "statusCheckRollup": [
                        actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                        actions_check("Infrastructure checks", "validate", 11, 202, conclusion),
                    ],
                })),
                &skipped,
            )
            .unwrap();
            assert_eq!(res.checks, Checks::Failed(expected));
        }

        // Different workflowName, different job name, or foreign repo URL do not satisfy.
        let diff_workflow = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    actions_check("Other workflow", "validate", 11, 202, "SUCCESS"),
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(
            diff_workflow.checks,
            Checks::Failed(vec!["validate".into()])
        );

        let diff_name = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    actions_check("Infrastructure checks", "rust-controllers", 11, 202, "SUCCESS"),
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(diff_name.checks, Checks::Failed(vec!["validate".into()]));

        let foreign_repo = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {
                        "__typename": "CheckRun",
                        "workflowName": "Infrastructure checks",
                        "name": "validate",
                        "status": "COMPLETED",
                        "conclusion": "SUCCESS",
                        "startedAt": "2026-11-24T05:05:00Z",
                        "detailsUrl": "https://github.com/other/repo/actions/runs/11/job/202",
                    },
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(foreign_repo.checks, Checks::Failed(vec!["validate".into()]));

        // Real non-billing FAILURE stays Failed even with a passing same-(workflowName, name) Actions run.
        let real_failure = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 999, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 11, 202, "SUCCESS"),
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(real_failure.checks, Checks::Failed(vec!["validate".into()]));

        // Two workflows sharing the same job name: exact (workflowName, name) Actions fallbacks
        // resolve each workflow unambiguously without permitting cross-workflow or CircleCI fallback.
        let multi_skipped: BTreeSet<String> = ["101".into(), "201".into()].into_iter().collect();
        let both_resolved = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Workflow A", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Workflow B", "rust-controllers", 11, 201, "FAILURE"),
                    actions_check("Workflow A", "rust-controllers", 12, 301, "SUCCESS"),
                    actions_check("Workflow B", "rust-controllers", 13, 401, "SUCCESS"),
                ],
            })),
            &multi_skipped,
        )
        .unwrap();
        assert_eq!(both_resolved.checks, Checks::Passed);

        let only_one_resolved = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Workflow A", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Workflow B", "rust-controllers", 11, 201, "FAILURE"),
                    actions_check("Workflow A", "rust-controllers", 12, 301, "SUCCESS"),
                    // Ambiguous non-Actions status still cannot cover Workflow B.
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                ],
            })),
            &multi_skipped,
        )
        .unwrap();
        assert_eq!(
            only_one_resolved.checks,
            Checks::Failed(vec!["rust-controllers".into()])
        );
    }

    #[test]
    fn parse_billing_skipped_jobs_accepts_only_zero_step_billing_annotations() {
        let graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [
                                {
                                    "app": {"slug": "github-actions"},
                                    "checkRuns": {
                                        "nodes": [
                                            // Valid: 0 steps, 1 billing FAILURE + 1 NOTICE on .github.
                                            {
                                                "databaseId": 101,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                        },
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "NOTICE",
                                                            "message": "Runner notice"
                                                        }
                                                    ]
                                                }
                                            },
                                            // Rejected: ran steps.
                                            {
                                                "databaseId": 102,
                                                "steps": {"totalCount": 3},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                    }]
                                                }
                                            },
                                            // Rejected: non-.github annotation path.
                                            {
                                                "databaseId": 103,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": "src/main.rs",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                    }]
                                                }
                                            },
                                            // Rejected: truncated annotations.
                                            {
                                                "databaseId": 104,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                    }]
                                                }
                                            },
                                            // Rejected: WARNING alongside billing FAILURE.
                                            {
                                                "databaseId": 106,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                        },
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "WARNING",
                                                            "message": "Other warning"
                                                        }
                                                    ]
                                                }
                                            },
                                            // Rejected: non-billing FAILURE on .github.
                                            {
                                                "databaseId": 107,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "Workflow syntax error"
                                                    }]
                                                }
                                            },
                                            // Rejected: duplicate billing FAILURE annotations.
                                            {
                                                "databaseId": 108,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                        },
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                        }
                                                    ]
                                                }
                                            }
                                        ]
                                    }
                                },
                                // Rejected: non-github-actions app.
                                {
                                    "app": {"slug": "other-ci"},
                                    "checkRuns": {
                                        "nodes": [{
                                            "databaseId": 105,
                                            "steps": {"totalCount": 0},
                                            "annotations": {
                                                "totalCount": 1,
                                                "nodes": [{
                                                    "path": ".github",
                                                    "annotationLevel": "FAILURE",
                                                    "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                }]
                                            }
                                        }]
                                    }
                                }
                            ]
                        }
                    }
                }
            }
        });
        let skipped = parse_billing_skipped_jobs(&graphql);
        assert_eq!(skipped, BTreeSet::from(["101".to_owned()]));
    }

    #[test]
    fn parse_billing_skipped_jobs_accepts_actions_budget_refusal_annotation() {
        let budget_msg =
            "The job was not started because an Actions budget is preventing further use.";
        let legacy_msg = "The job was not started because recent account payments have failed or your spending limit needs to be increased.";
        let graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [
                                {
                                    "app": {"slug": "github-actions"},
                                    "checkRuns": {
                                        "nodes": [
                                            // Valid: 0 steps, sole Actions budget FAILURE on .github.
                                            {
                                                "databaseId": 201,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": budget_msg
                                                    }]
                                                }
                                            },
                                            // Valid: 0 steps, Actions budget FAILURE + NOTICE on .github.
                                            {
                                                "databaseId": 202,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": budget_msg
                                                        },
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "NOTICE",
                                                            "message": "Runner notice"
                                                        }
                                                    ]
                                                }
                                            },
                                            // Valid: legacy spending-limit prefix still accepted alongside budget wording.
                                            {
                                                "databaseId": 203,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": legacy_msg
                                                    }]
                                                }
                                            },
                                            // Rejected: non-zero steps.
                                            {
                                                "databaseId": 204,
                                                "steps": {"totalCount": 1},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": budget_msg
                                                    }]
                                                }
                                            },
                                            // Rejected: non-.github path.
                                            {
                                                "databaseId": 205,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": "Cargo.toml",
                                                        "annotationLevel": "FAILURE",
                                                        "message": budget_msg
                                                    }]
                                                }
                                            },
                                            // Rejected: WARNING alongside budget FAILURE.
                                            {
                                                "databaseId": 206,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": budget_msg
                                                        },
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "WARNING",
                                                            "message": "Other warning"
                                                        }
                                                    ]
                                                }
                                            },
                                            // Rejected: non-billing FAILURE annotation on .github.
                                            {
                                                "databaseId": 207,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "Workflow syntax error"
                                                    }]
                                                }
                                            },
                                            // Rejected: truncated/non-matching budget wording without trailing period.
                                            {
                                                "databaseId": 208,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because an Actions budget is preventing further use"
                                                    }]
                                                }
                                            },
                                            // Rejected: two billing FAILURE annotations (legacy + budget).
                                            {
                                                "databaseId": 209,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 2,
                                                    "nodes": [
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": legacy_msg
                                                        },
                                                        {
                                                            "path": ".github",
                                                            "annotationLevel": "FAILURE",
                                                            "message": budget_msg
                                                        }
                                                    ]
                                                }
                                            },
                                            // Rejected: NOTICE level instead of FAILURE.
                                            {
                                                "databaseId": 210,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "NOTICE",
                                                        "message": budget_msg
                                                    }]
                                                }
                                            }
                                        ]
                                    }
                                },
                                // Rejected: non-github-actions app.
                                {
                                    "app": {"slug": "other-ci"},
                                    "checkRuns": {
                                        "nodes": [{
                                            "databaseId": 211,
                                            "steps": {"totalCount": 0},
                                            "annotations": {
                                                "totalCount": 1,
                                                "nodes": [{
                                                    "path": ".github",
                                                    "annotationLevel": "FAILURE",
                                                    "message": budget_msg
                                                }]
                                            }
                                        }]
                                    }
                                }
                            ]
                        }
                    }
                }
            }
        });
        let skipped = parse_billing_skipped_jobs(&graphql);
        assert_eq!(
            skipped,
            BTreeSet::from(["201".to_owned(), "202".to_owned(), "203".to_owned()])
        );
    }

    #[test]
    fn actions_budget_refusal_resolves_circleci_and_tier3_actions_fallbacks() {
        let graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [{
                                "app": {"slug": "github-actions"},
                                "checkRuns": {
                                    "nodes": [
                                        {
                                            "databaseId": 101,
                                            "steps": {"totalCount": 0},
                                            "annotations": {
                                                "totalCount": 1,
                                                "nodes": [{
                                                    "path": ".github",
                                                    "annotationLevel": "FAILURE",
                                                    "message": "The job was not started because an Actions budget is preventing further use."
                                                }]
                                            }
                                        },
                                        {
                                            "databaseId": 102,
                                            "steps": {"totalCount": 0},
                                            "annotations": {
                                                "totalCount": 1,
                                                "nodes": [{
                                                    "path": ".github",
                                                    "annotationLevel": "FAILURE",
                                                    "message": "The job was not started because an Actions budget is preventing further use."
                                                }]
                                            }
                                        }
                                    ]
                                }
                            }]
                        }
                    }
                }
            }
        });
        let skipped = parse_billing_skipped_jobs(&graphql);
        assert_eq!(
            skipped,
            BTreeSet::from(["101".to_owned(), "102".to_owned()])
        );

        // CircleCI fallback passes both budget-refused jobs.
        let circleci = parse_pull_request_with_billing_skipped(
            &view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(circleci.merge_state, MergeState::Clean);
        assert_eq!(circleci.checks, Checks::Passed);

        // Tier-3 same-(workflowName, name) Actions fallback passes both budget-refused jobs.
        let tier3 = parse_pull_request_with_billing_skipped(
            &view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    actions_check("Infrastructure checks", "rust-controllers", 11, 201, "SUCCESS"),
                    actions_check("Infrastructure checks", "validate", 11, 202, "SUCCESS"),
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(tier3.merge_state, MergeState::Clean);
        assert_eq!(tier3.checks, Checks::Passed);

        // Missing fallback for a budget-refused job stays Failed, while marking
        // `billing_refused_checks` so `advance_pr` defers without voiding `review: pass`.
        let missing = parse_pull_request_with_billing_skipped(
            &view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(missing.checks, Checks::Failed(vec!["validate".into()]));
        assert_eq!(
            missing.billing_refused_checks,
            vec!["rust-controllers".to_owned(), "validate".to_owned()]
        );
        assert!(missing.only_billing_refused_failures());
        assert_eq!(
            circleci.billing_refused_checks,
            vec!["rust-controllers".to_owned(), "validate".to_owned()]
        );
        assert!(!circleci.only_billing_refused_failures());
    }

    #[test]
    fn billing_refused_checks_cleared_when_any_real_non_billing_check_fails() {
        let skipped: BTreeSet<String> = ["101".into()].into_iter().collect();

        // Mix of billing-refused Actions job + real Actions failure (id 999 not in skipped):
        // must clear `billing_refused_checks` so real CI failures still void after hold cap.
        let mixed_actions = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "rust-test", 10, 999, "FAILURE"),
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert_eq!(
            mixed_actions.checks,
            Checks::Failed(vec!["validate".into(), "rust-test".into()])
        );
        assert!(mixed_actions.billing_refused_checks.is_empty());
        assert!(!mixed_actions.only_billing_refused_failures());

        // Mix of billing-refused Actions job + real CircleCI failure: also clears.
        let mixed_circleci = parse_pull_request_with_billing_skipped(
            &view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 101, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "FAILURE"},
                ],
            })),
            &skipped,
        )
        .unwrap();
        assert!(mixed_circleci.billing_refused_checks.is_empty());
        assert!(!mixed_circleci.only_billing_refused_failures());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gh_cli_view_queries_graphql_only_when_all_failed_checks_are_actions() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls.log");
        let view_json = dir.path().join("view.json");
        let graphql_json = dir.path().join("graphql.json");
        let compare_json = dir.path().join("compare.json");
        let fake_gh = dir.path().join("gh");
        let script = format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nif [ \"$1\" = \"pr\" ]; then\n  cat \"{}\"\n  exit 0\nfi\ncase \"$*\" in\n  *\"/compare/\"*) cat \"{}\" ;;\n  *) cat \"{}\" ;;\nesac\n",
            log.display(),
            view_json.display(),
            compare_json.display(),
            graphql_json.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);
        std::fs::write(
            &compare_json,
            json!({"ahead_by": 0, "behind_by": 1, "status": "behind"}).to_string(),
        )
        .unwrap();

        let cli = GhCli::new(fake_gh);

        // Case 1: passing checks -> exactly 1 gh call (no GraphQL call).
        std::fs::write(
            &view_json,
            view(json!({
                "statusCheckRollup": [
                    actions_check("CI", "rust", 10, 101, "SUCCESS"),
                ],
            }))
            .to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.checks, Checks::Passed);
        let calls = std::fs::read_to_string(&log).unwrap();
        assert_eq!(calls.lines().count(), 1);
        assert!(calls.starts_with("pr view "));

        // Case 2: billing-refused Actions jobs + passing CircleCI -> 3 calls (pr view + graphql + compare) -> Passed.
        std::fs::write(&log, "").unwrap();
        std::fs::write(
            &view_json,
            view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            }))
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            &graphql_json,
            json!({
                "data": {
                    "repository": {
                        "object": {
                            "checkSuites": {
                                "nodes": [{
                                    "app": {"slug": "github-actions"},
                                    "checkRuns": {
                                        "nodes": [
                                            {
                                                "databaseId": 101,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                    }]
                                                }
                                            },
                                            {
                                                "databaseId": 102,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                                    }]
                                                }
                                            }
                                        ]
                                    }
                                }]
                            }
                        }
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 3);
        assert!(calls[1].starts_with("api --hostname github.com graphql "));
        assert_eq!(
            calls[2],
            "api --hostname github.com repos/o/r/compare/abc123...main?per_page=1"
        );

        // Case 2b: billing-refused Actions jobs + passing same-(workflowName, name) Actions
        // fallback (e.g. workflow_dispatch) -> 3 calls (pr view + graphql + compare) -> Passed + Clean.
        std::fs::write(&log, "").unwrap();
        std::fs::write(
            &view_json,
            view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    actions_check("Infrastructure checks", "rust-controllers", 11, 201, "SUCCESS"),
                    actions_check("Infrastructure checks", "validate", 11, 202, "SUCCESS"),
                ],
            }))
            .to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 3);
        assert!(calls[1].starts_with("api --hostname github.com graphql "));
        assert_eq!(
            calls[2],
            "api --hostname github.com repos/o/r/compare/abc123...main?per_page=1"
        );

        // Case 2c: Actions budget refusal wording + passing CircleCI -> Passed + Clean.
        std::fs::write(&log, "").unwrap();
        std::fs::write(
            &view_json,
            view(json!({
                "mergeStateStatus": "UNSTABLE",
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "rust-controllers", 10, 101, "FAILURE"),
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            }))
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            &graphql_json,
            json!({
                "data": {
                    "repository": {
                        "object": {
                            "checkSuites": {
                                "nodes": [{
                                    "app": {"slug": "github-actions"},
                                    "checkRuns": {
                                        "nodes": [
                                            {
                                                "databaseId": 101,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because an Actions budget is preventing further use."
                                                    }]
                                                }
                                            },
                                            {
                                                "databaseId": 102,
                                                "steps": {"totalCount": 0},
                                                "annotations": {
                                                    "totalCount": 1,
                                                    "nodes": [{
                                                        "path": ".github",
                                                        "annotationLevel": "FAILURE",
                                                        "message": "The job was not started because an Actions budget is preventing further use."
                                                    }]
                                                }
                                            }
                                        ]
                                    }
                                }]
                            }
                        }
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 3);
        assert!(calls[1].starts_with("api --hostname github.com graphql "));
        assert_eq!(
            calls[2],
            "api --hostname github.com repos/o/r/compare/abc123...main?per_page=1"
        );

        // Case 3: non-Actions failure alongside Actions failure -> 1 call only (no GraphQL call).
        std::fs::write(&log, "").unwrap();
        std::fs::write(
            &view_json,
            view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "FAILURE"},
                ],
            }))
            .to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(
            pr.checks,
            Checks::Failed(vec!["validate".into(), "ci/circleci: validate".into()])
        );
        assert_eq!(std::fs::read_to_string(&log).unwrap().lines().count(), 1);

        // Case 4: GraphQL errors with null commit object propagate as an error instead of
        // silently downgrading to Failed.
        std::fs::write(&log, "").unwrap();
        std::fs::write(
            &view_json,
            view(json!({
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 102, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            }))
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            &graphql_json,
            json!({
                "data": {"repository": {"object": null}},
                "errors": [{"message": "API rate limit exceeded"}],
            })
            .to_string(),
        )
        .unwrap();
        assert!(
            cli.view(dir.path(), "https://github.com/o/r/pull/7")
                .await
                .is_err()
        );
    }

    #[test]
    fn parse_compare_ahead_by_validates_integer_field() {
        assert_eq!(
            parse_compare_ahead_by(&json!({"ahead_by": 0, "behind_by": 3, "status": "behind"}))
                .unwrap(),
            0
        );
        assert_eq!(
            parse_compare_ahead_by(&json!({"ahead_by": 0, "behind_by": 0, "status": "identical"}))
                .unwrap(),
            0
        );
        assert_eq!(
            parse_compare_ahead_by(&json!({"ahead_by": 2, "behind_by": 5, "status": "diverged"}))
                .unwrap(),
            2
        );
        for malformed in [
            json!({}),
            json!({"message": "Not Found"}),
            json!({"ahead_by": null}),
            json!({"ahead_by": -1}),
            json!({"ahead_by": "2"}),
            json!({"ahead_by": 1.5}),
            json!({"ahead_by": true}),
            json!([]),
            json!(null),
        ] {
            assert!(
                parse_compare_ahead_by(&malformed).is_err(),
                "expected error for {malformed}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gh_cli_view_promotes_behind_base_billing_fallback_prs() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls.log");
        let view_json = dir.path().join("view.json");
        let graphql_json = dir.path().join("graphql.json");
        let compare_json = dir.path().join("compare.json");
        let compare_fail = dir.path().join("compare.fail");
        let fake_gh = dir.path().join("gh");
        let script = format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nif [ \"$1\" = \"pr\" ]; then\n  cat \"{}\"\n  exit 0\nfi\ncase \"$*\" in\n  *\"/compare/\"*)\n    if [ -f \"{}\" ]; then\n      echo \"HTTP 502 Bad Gateway\" >&2\n      exit 1\n    fi\n    cat \"{}\"\n    ;;\n  *)\n    cat \"{}\"\n    ;;\nesac\n",
            log.display(),
            view_json.display(),
            compare_fail.display(),
            compare_json.display(),
            graphql_json.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);

        let cli = GhCli::new(fake_gh);
        let billing_graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [{
                                "app": {"slug": "github-actions"},
                                "checkRuns": {
                                    "nodes": [{
                                        "databaseId": 101,
                                        "steps": {"totalCount": 0},
                                        "annotations": {
                                            "totalCount": 1,
                                            "nodes": [{
                                                "path": ".github",
                                                "annotationLevel": "FAILURE",
                                                "message": "The job was not started because recent account payments have failed or your spending limit needs to be increased."
                                            }]
                                        }
                                    }]
                                }
                            }]
                        }
                    }
                }
            }
        });
        let billing_view = |merge_state_status: &str, base_ref: &str, is_draft: bool| {
            view(json!({
                "isDraft": is_draft,
                "baseRefName": base_ref,
                "mergeStateStatus": merge_state_status,
                "statusCheckRollup": [
                    actions_check("Infrastructure checks", "validate", 10, 101, "FAILURE"),
                    {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                ],
            }))
        };

        // ahead_by > 0 promotes Clean -> Behind.
        std::fs::write(&log, "").unwrap();
        std::fs::write(&view_json, billing_view("CLEAN", "main", false).to_string()).unwrap();
        std::fs::write(&graphql_json, billing_graphql.to_string()).unwrap();
        std::fs::write(
            &compare_json,
            json!({"ahead_by": 2, "behind_by": 5, "status": "diverged"}).to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.merge_state, MergeState::Behind);
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 3, "calls: {calls:?}");
        assert_eq!(
            calls[2],
            "api --hostname github.com repos/o/r/compare/abc123...main?per_page=1"
        );

        // ahead_by == 0 keeps Clean and URL-encodes base_ref.
        std::fs::write(&log, "").unwrap();
        std::fs::write(
            &view_json,
            billing_view("UNSTABLE", "release/1.0#hotfix", false).to_string(),
        )
        .unwrap();
        std::fs::write(
            &compare_json,
            json!({"ahead_by": 0, "behind_by": 3, "status": "behind"}).to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 3, "calls: {calls:?}");
        assert_eq!(
            calls[2],
            "api --hostname github.com repos/o/r/compare/abc123...release%2F1.0%23hotfix?per_page=1"
        );

        // Empty billing_skipped_jobs makes no compare call.
        std::fs::write(&log, "").unwrap();
        std::fs::write(&view_json, billing_view("CLEAN", "main", false).to_string()).unwrap();
        std::fs::write(
            &graphql_json,
            json!({"data": {"repository": {"object": {"checkSuites": {"nodes": []}}}}}).to_string(),
        )
        .unwrap();
        let pr = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap();
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Failed(vec!["validate".into()]));
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 2, "calls: {calls:?}");
        assert!(calls.iter().all(|c| !c.contains("/compare/")));

        // Non-Clean merge_state (draft -> Waits, or already BEHIND) makes no compare call.
        std::fs::write(&graphql_json, billing_graphql.to_string()).unwrap();
        for (status, draft, expected) in [
            ("CLEAN", true, MergeState::Waits),
            ("BEHIND", false, MergeState::Behind),
        ] {
            std::fs::write(&log, "").unwrap();
            std::fs::write(&view_json, billing_view(status, "main", draft).to_string()).unwrap();
            let pr = cli
                .view(dir.path(), "https://github.com/o/r/pull/7")
                .await
                .unwrap();
            assert_eq!(pr.merge_state, expected);
            let calls: Vec<String> = std::fs::read_to_string(&log)
                .unwrap()
                .lines()
                .map(str::to_owned)
                .collect();
            assert_eq!(calls.len(), 2, "calls: {calls:?}");
            assert!(calls.iter().all(|c| !c.contains("/compare/")));
        }

        // Compare API failure fails closed.
        std::fs::write(&view_json, billing_view("CLEAN", "main", false).to_string()).unwrap();
        std::fs::write(&compare_fail, "").unwrap();
        let err = cli
            .view(dir.path(), "https://github.com/o/r/pull/7")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("compare/abc123...main?per_page=1"),
            "unexpected error: {err:#}"
        );
        std::fs::remove_file(&compare_fail).unwrap();

        // Malformed or invalid JSON compare responses fail closed.
        for bad_body in [
            "not-json".to_owned(),
            json!({"message": "Not Found"}).to_string(),
            json!({"ahead_by": -1}).to_string(),
        ] {
            std::fs::write(&compare_json, bad_body).unwrap();
            assert!(
                cli.view(dir.path(), "https://github.com/o/r/pull/7")
                    .await
                    .is_err()
            );
        }

        // Empty baseRefName fails closed without running a broken compare call.
        std::fs::write(&log, "").unwrap();
        std::fs::write(&view_json, billing_view("CLEAN", "", false).to_string()).unwrap();
        std::fs::write(
            &compare_json,
            json!({"ahead_by": 0, "behind_by": 0, "status": "identical"}).to_string(),
        )
        .unwrap();
        assert!(
            cli.view(dir.path(), "https://github.com/o/r/pull/7")
                .await
                .is_err()
        );
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert!(calls.iter().all(|c| !c.contains("/compare/")));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gh_cli_view_retries_transient_unknown_and_promotes_billing_skipped_behind() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls.log");
        let view_count = dir.path().join("view_count");
        let view_first = dir.path().join("view_first.json");
        let view_next = dir.path().join("view_next.json");
        let graphql_json = dir.path().join("graphql.json");
        let compare_json = dir.path().join("compare.json");
        let fake_gh = dir.path().join("gh");
        let script = format!(
            r#"#!/bin/sh
echo "$*" >> "{log}"
if [ "$1" = "pr" ] && [ "$2" = "view" ]; then
  n=0
  if [ -f "{cnt}" ]; then
    n=$(cat "{cnt}")
  fi
  n=$((n + 1))
  echo "$n" > "{cnt}"
  if [ "$n" -eq 1 ]; then
    cat "{v1}"
  else
    cat "{v2}"
  fi
  exit 0
fi
if [ "$1" = "api" ] && [ "$4" = "graphql" ]; then
  cat "{gql}"
  exit 0
fi
if [ "$1" = "api" ]; then
  cat "{cmp}"
  exit 0
fi
exit 1
"#,
            log = log.display(),
            cnt = view_count.display(),
            v1 = view_first.display(),
            v2 = view_next.display(),
            gql = graphql_json.display(),
            cmp = compare_json.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);
        let cli = GhCli::new(fake_gh).with_unknown_retry_delay(Duration::ZERO);
        let url = "https://github.com/o/r/pull/7";

        let billing_graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [{
                                "app": {"slug": "github-actions"},
                                "checkRuns": {
                                    "nodes": [{
                                        "databaseId": 101,
                                        "steps": {"totalCount": 0},
                                        "annotations": {
                                            "totalCount": 1,
                                            "nodes": [{
                                                "path": ".github",
                                                "annotationLevel": "FAILURE",
                                                "message": "The job was not started because an Actions budget is preventing further use.",
                                            }],
                                        },
                                    }],
                                },
                            }],
                        },
                    },
                },
            },
        });
        std::fs::write(&graphql_json, billing_graphql.to_string()).unwrap();

        // 1. Transient UNKNOWN on attempt 1 settles to MERGEABLE/UNSTABLE on attempt 2.
        let unknown_green = view(json!({
            "mergeable": "UNKNOWN",
            "mergeStateStatus": "UNKNOWN",
            "statusCheckRollup": [
                actions_check("Infrastructure checks", "validate", 10, 101, "FAILURE"),
                {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
            ],
        }));
        let settled_green = view(json!({
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "UNSTABLE",
            "statusCheckRollup": [
                actions_check("Infrastructure checks", "validate", 10, 101, "FAILURE"),
                {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
            ],
        }));
        std::fs::write(&log, "").unwrap();
        let _ = std::fs::remove_file(&view_count);
        std::fs::write(&view_first, unknown_green.to_string()).unwrap();
        std::fs::write(&view_next, settled_green.to_string()).unwrap();
        std::fs::write(&compare_json, json!({"ahead_by": 0}).to_string()).unwrap();

        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(pr.merge_state, MergeState::Clean);
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 4, "2 views + graphql + compare: {calls:?}");
        assert!(calls[0].starts_with("pr view "));
        assert!(calls[1].starts_with("pr view "));

        // 2. Persistent UNKNOWN on a behind-base billing-skipped PR with NO fallback yet
        //    (e.g. ci-dispatcher withheld CircleCI because head does not contain main):
        //    exhausts retries (3 views), still queries compare, and promotes Unknown -> Behind.
        let unknown_withheld = view(json!({
            "mergeable": "UNKNOWN",
            "mergeStateStatus": "UNKNOWN",
            "statusCheckRollup": [
                actions_check("Infrastructure checks", "validate", 10, 101, "FAILURE"),
            ],
        }));
        std::fs::write(&log, "").unwrap();
        let _ = std::fs::remove_file(&view_count);
        std::fs::write(&view_first, unknown_withheld.to_string()).unwrap();
        std::fs::write(&view_next, unknown_withheld.to_string()).unwrap();
        std::fs::write(&compare_json, json!({"ahead_by": 12}).to_string()).unwrap();

        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(pr.merge_state, MergeState::Behind);
        assert_eq!(pr.checks, Checks::Failed(vec!["validate".into()]));
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 5, "3 views + graphql + compare: {calls:?}");
        assert!(calls[4].contains("/compare/abc123...main?per_page=1"));

        // 3. Persistent UNKNOWN on an up-to-date (ahead_by == 0) billing-skipped PR stays
        //    Unknown (never promoted to Clean).
        std::fs::write(&log, "").unwrap();
        let _ = std::fs::remove_file(&view_count);
        std::fs::write(&view_first, unknown_green.to_string()).unwrap();
        std::fs::write(&view_next, unknown_green.to_string()).unwrap();
        std::fs::write(&compare_json, json!({"ahead_by": 0}).to_string()).unwrap();

        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(pr.merge_state, MergeState::Unknown);
        assert_eq!(pr.checks, Checks::Passed);

        // 4. Persistent UNKNOWN on a normal non-billing PR retries bounded times and returns
        //    Unknown without calling graphql or compare.
        let unknown_plain = view(json!({
            "mergeable": "UNKNOWN",
            "mergeStateStatus": "UNKNOWN",
            "statusCheckRollup": [],
        }));
        std::fs::write(&log, "").unwrap();
        let _ = std::fs::remove_file(&view_count);
        std::fs::write(&view_first, unknown_plain.to_string()).unwrap();
        std::fs::write(&view_next, unknown_plain.to_string()).unwrap();

        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(pr.merge_state, MergeState::Unknown);
        assert_eq!(pr.checks, Checks::Passed);
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(calls.len(), 3, "only 1 + 2 retry views: {calls:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gh_cli_view_marks_draft_budget_refused_zero_step_checks_and_rejects_non_billing_zero_step_failures()
     {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls.log");
        let view_json = dir.path().join("view.json");
        let graphql_json = dir.path().join("graphql.json");
        let fake_gh = dir.path().join("gh");
        let script = format!(
            r#"#!/bin/sh
echo "$*" >> "{log}"
if [ "$1" = "pr" ] && [ "$2" = "view" ]; then
  cat "{view}"
  exit 0
fi
if [ "$1" = "api" ] && [ "$4" = "graphql" ]; then
  cat "{gql}"
  exit 0
fi
exit 1
"#,
            log = log.display(),
            view = view_json.display(),
            gql = graphql_json.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);
        let cli = GhCli::new(fake_gh).with_unknown_retry_delay(Duration::ZERO);
        let url = "https://github.com/o/r/pull/329";

        let budget_graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [{
                                "app": {"slug": "github-actions"},
                                "checkRuns": {
                                    "nodes": [
                                        {
                                            "databaseId": 101,
                                            "steps": {"totalCount": 0},
                                            "annotations": {
                                                "totalCount": 1,
                                                "nodes": [{
                                                    "path": ".github",
                                                    "annotationLevel": "FAILURE",
                                                    "message": "The job was not started because an Actions budget is preventing further use.",
                                                }],
                                            },
                                        },
                                        {
                                            "databaseId": 102,
                                            "steps": {"totalCount": 0},
                                            "annotations": {
                                                "totalCount": 1,
                                                "nodes": [{
                                                    "path": ".github",
                                                    "annotationLevel": "FAILURE",
                                                    "message": "The job was not started because an Actions budget is preventing further use.",
                                                }],
                                            },
                                        },
                                    ],
                                },
                            }],
                        },
                    },
                },
            },
        });
        std::fs::write(&graphql_json, budget_graphql.to_string()).unwrap();

        // 1. Pre-fallback snapshot on a draft PR: both 0-step Actions jobs failed for budget
        //    refusal and no CircleCI fallback status has arrived yet.
        let pre_fallback = view(json!({
            "url": url,
            "isDraft": true,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "DRAFT",
            "statusCheckRollup": [
                actions_check("CI", "rust-controllers", 51843670312_u64, 101, "FAILURE"),
                actions_check("CI", "validate", 51843670312_u64, 102, "FAILURE"),
            ],
        }));
        std::fs::write(&log, "").unwrap();
        std::fs::write(&view_json, pre_fallback.to_string()).unwrap();

        let pr = cli.view(dir.path(), url).await.unwrap();
        assert!(pr.draft);
        assert_eq!(
            pr.checks,
            Checks::Failed(vec!["rust-controllers".into(), "validate".into()])
        );
        assert_eq!(
            pr.billing_refused_checks,
            vec!["rust-controllers".to_owned(), "validate".to_owned()]
        );
        assert!(pr.only_billing_refused_failures());
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            calls.len(),
            2,
            "draft PR needs only view + graphql: {calls:?}"
        );

        // 2. Staggered fallback arrival: ci/circleci: validate posted PENDING while
        //    rust-controllers still awaits its fallback status -> still pure billing refusal.
        let partial_fallback = view(json!({
            "url": url,
            "isDraft": true,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "DRAFT",
            "statusCheckRollup": [
                actions_check("CI", "rust-controllers", 51843670312_u64, 101, "FAILURE"),
                actions_check("CI", "validate", 51843670312_u64, 102, "FAILURE"),
                {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "PENDING"},
            ],
        }));
        std::fs::write(&view_json, partial_fallback.to_string()).unwrap();
        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(pr.checks, Checks::Failed(vec!["rust-controllers".into()]));
        assert_eq!(
            pr.billing_refused_checks,
            vec!["rust-controllers".to_owned(), "validate".to_owned()]
        );
        assert!(pr.only_billing_refused_failures());

        // 3. Both CircleCI fallbacks succeed -> Checks::Passed.
        let passed_fallback = view(json!({
            "url": url,
            "isDraft": true,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "DRAFT",
            "statusCheckRollup": [
                actions_check("CI", "rust-controllers", 51843670312_u64, 101, "FAILURE"),
                actions_check("CI", "validate", 51843670312_u64, 102, "FAILURE"),
                {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "SUCCESS"},
                {"__typename": "StatusContext", "context": "ci/circleci: rust-controllers", "state": "SUCCESS"},
            ],
        }));
        std::fs::write(&view_json, passed_fallback.to_string()).unwrap();
        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(pr.checks, Checks::Passed);
        assert_eq!(
            pr.passed_checks,
            vec![
                "ci/circleci: validate".to_owned(),
                "ci/circleci: rust-controllers".to_owned()
            ]
        );
        assert!(!pr.only_billing_refused_failures());

        // 4. Genuine 0-step Actions failure without a billing annotation (e.g. invalid
        //    workflow YAML) must NOT be classified as billing-refused.
        let non_billing_graphql = json!({
            "data": {
                "repository": {
                    "object": {
                        "checkSuites": {
                            "nodes": [{
                                "app": {"slug": "github-actions"},
                                "checkRuns": {
                                    "nodes": [{
                                        "databaseId": 101,
                                        "steps": {"totalCount": 0},
                                        "annotations": {
                                            "totalCount": 1,
                                            "nodes": [{
                                                "path": ".github",
                                                "annotationLevel": "FAILURE",
                                                "message": "Invalid workflow file: .github/workflows/ci.yml#L12",
                                            }],
                                        },
                                    }],
                                },
                            }],
                        },
                    },
                },
            },
        });
        std::fs::write(&graphql_json, non_billing_graphql.to_string()).unwrap();
        std::fs::write(&view_json, pre_fallback.to_string()).unwrap();
        let pr = cli.view(dir.path(), url).await.unwrap();
        assert_eq!(
            pr.checks,
            Checks::Failed(vec!["rust-controllers".into(), "validate".into()])
        );
        assert!(pr.billing_refused_checks.is_empty());
        assert!(!pr.only_billing_refused_failures());

        // 5. Fallback CircleCI check genuinely fails -> non-Actions failure short-circuits
        //    GraphQL and is NOT classified as billing-refused.
        let failed_fallback = view(json!({
            "url": url,
            "isDraft": true,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "DRAFT",
            "statusCheckRollup": [
                actions_check("CI", "rust-controllers", 51843670312_u64, 101, "FAILURE"),
                actions_check("CI", "validate", 51843670312_u64, 102, "FAILURE"),
                {"__typename": "StatusContext", "context": "ci/circleci: validate", "state": "FAILURE"},
            ],
        }));
        std::fs::write(&log, "").unwrap();
        std::fs::write(&graphql_json, budget_graphql.to_string()).unwrap();
        std::fs::write(&view_json, failed_fallback.to_string()).unwrap();
        let pr = cli.view(dir.path(), url).await.unwrap();
        assert!(pr.billing_refused_checks.is_empty());
        assert!(!pr.only_billing_refused_failures());
        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            calls.len(),
            1,
            "genuine non-Actions failure must skip GraphQL billing lookup: {calls:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gh_cli_ready_runs_pr_ready_and_propagates_errors() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls.log");
        let fail_flag = dir.path().join("fail");
        let fake_gh = dir.path().join("gh");
        let script = format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nif [ -f \"{}\" ]; then\n  echo \"not a draft or forbidden\" >&2\n  exit 1\nfi\n",
            log.display(),
            fail_flag.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);

        let cli = GhCli::new(fake_gh);
        let url = "https://github.com/o/r/pull/7";
        cli.ready(dir.path(), url).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&log).unwrap().trim(),
            format!("pr ready {url}")
        );

        std::fs::write(&fail_flag, "").unwrap();
        let err = cli.ready(dir.path(), url).await.unwrap_err();
        assert!(
            err.to_string().contains("gh pr ready failed"),
            "unexpected error: {err:#}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn merge_caches_repo_view_flag_across_merges_in_same_repo() {
        let dir = tempfile::tempdir().unwrap();
        let fake_gh = dir.path().join("gh");
        let log = dir.path().join("gh.log");
        let script = format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nif [ \"$1\" = \"repo\" ]; then\n  echo '{{\"mergeCommitAllowed\":false,\"squashMergeAllowed\":true,\"rebaseMergeAllowed\":false}}'\nfi\n",
            log.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);

        let cli = GhCli::new(fake_gh);
        assert_eq!(
            cli.merge(dir.path(), "https://github.com/o/r/pull/1", "aaa111")
                .await
                .unwrap(),
            MergeSubmit::Submitted
        );
        assert_eq!(
            cli.merge(dir.path(), "https://github.com/o/r/pull/2", "bbb222")
                .await
                .unwrap(),
            MergeSubmit::Submitted
        );

        let calls: Vec<String> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        let repo_views = calls
            .iter()
            .filter(|line| line.starts_with("repo view "))
            .count();
        assert_eq!(
            repo_views, 1,
            "expected cached gh repo view, calls: {calls:?}"
        );
        assert!(
            calls
                .iter()
                .any(|l| l.contains("pr merge https://github.com/o/r/pull/2 --squash")),
            "calls: {calls:?}"
        );
    }

    #[test]
    fn merge_already_in_progress_stderr_matcher_is_case_insensitive_and_specific() {
        assert!(is_merge_already_in_progress_stderr(
            "GraphQL: Merge already in progress (mergePullRequest)"
        ));
        assert!(is_merge_already_in_progress_stderr(
            "graphql: MERGE ALREADY IN PROGRESS (mergePullRequest)"
        ));
        assert!(is_merge_already_in_progress_stderr(
            "GraphQL: Pull request is already merged (mergePullRequest)"
        ));
        assert!(is_merge_already_in_progress_stderr(
            "X Pull request #572 was Already Merged"
        ));

        // Genuine merge failures must never be treated as already-in-progress.
        assert!(!is_merge_already_in_progress_stderr(
            "GraphQL: Head branch was modified. Review and try the merge again. (mergePullRequest)"
        ));
        assert!(!is_merge_already_in_progress_stderr(
            "GraphQL: Pull Request is not mergeable (mergePullRequest)"
        ));
        assert!(!is_merge_already_in_progress_stderr(
            "GraphQL: Resource not accessible by integration (mergePullRequest)"
        ));
        assert!(!is_merge_already_in_progress_stderr(
            "GraphQL: Required status check \"rust\" is expected. (mergePullRequest)"
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gh_cli_merge_handles_already_in_progress_and_propagates_genuine_errors() {
        let dir = tempfile::tempdir().unwrap();
        let fake_gh = dir.path().join("gh");
        let stderr_file = dir.path().join("merge_stderr.txt");
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = \"repo\" ]; then\n  echo '{{\"mergeCommitAllowed\":true,\"squashMergeAllowed\":true,\"rebaseMergeAllowed\":false}}'\n  exit 0\nfi\nif [ -s \"{}\" ]; then\n  cat \"{}\" >&2\n  exit 1\nfi\n",
            stderr_file.display(),
            stderr_file.display(),
        );
        crate::test_script::write_script(&fake_gh, &script);

        let cli = GhCli::new(fake_gh);
        let url = "https://github.com/o/r/pull/584";
        let head = "1111111111111111111111111111111111111111";

        // 1. Clean merge exits 0 -> Submitted.
        std::fs::write(&stderr_file, "").unwrap();
        assert_eq!(
            cli.merge(dir.path(), url, head).await.unwrap(),
            MergeSubmit::Submitted
        );

        // 2. GraphQL "Merge already in progress" -> non-fatal AlreadyInProgress.
        std::fs::write(
            &stderr_file,
            "GraphQL: Merge already in progress (mergePullRequest)\n",
        )
        .unwrap();
        assert_eq!(
            cli.merge(dir.path(), url, head).await.unwrap(),
            MergeSubmit::AlreadyInProgress
        );

        // 3. "already merged" -> non-fatal AlreadyInProgress.
        std::fs::write(
            &stderr_file,
            "GraphQL: Pull request is already merged (mergePullRequest)\n",
        )
        .unwrap();
        assert_eq!(
            cli.merge(dir.path(), url, head).await.unwrap(),
            MergeSubmit::AlreadyInProgress
        );

        // 4. Genuine failures (head mismatch, unmergeable, permission) still return Err.
        for genuine in [
            "GraphQL: Head branch was modified. Review and try the merge again. (mergePullRequest)",
            "GraphQL: Pull Request is not mergeable (mergePullRequest)",
            "GraphQL: Resource not accessible by integration (mergePullRequest)",
        ] {
            std::fs::write(&stderr_file, format!("{genuine}\n")).unwrap();
            let err = cli.merge(dir.path(), url, head).await.unwrap_err();
            let msg = format!("{err:#}");
            assert!(
                msg.contains("gh pr merge --merge failed:") && msg.contains(genuine),
                "expected genuine failure error for {genuine:?}, got: {msg}"
            );
        }
    }

    #[test]
    fn commit_check_runs_parse_latest_attempt_for_target_job() {
        assert_eq!(
            parse_commit_check_runs(&json!({}), "image"),
            Checks::Pending
        );
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [{"id": 1, "name": "rust", "status": "completed", "conclusion": "success"}]}),
                "image"
            ),
            Checks::Pending
        );
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [{"id": 2, "name": "image", "status": "in_progress", "conclusion": null}]}),
                "image"
            ),
            Checks::Pending
        );
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {"id": 10, "name": "Image", "status": "completed", "conclusion": "failure"},
                    {"id": 20, "name": "image", "status": "completed", "conclusion": "success"}
                ]}),
                "image"
            ),
            Checks::Passed
        );
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {"id": 10, "name": "image", "status": "completed", "conclusion": "success"},
                    {"id": 25, "name": "image", "status": "completed", "conclusion": "failure"}
                ]}),
                "image"
            ),
            Checks::Failed(vec!["image (failure)".to_owned()])
        );
        // `neutral` never counts as a built image.
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {"id": 30, "name": "image", "status": "completed", "conclusion": "neutral"}
                ]}),
                "image"
            ),
            Checks::Failed(vec!["image (neutral)".to_owned()])
        );
        // `skipped` alone (e.g. PR-skipped check carried onto rebase/ff merge) stays Pending.
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {"id": 31, "name": "rust", "status": "completed", "conclusion": "success"},
                    {"id": 32, "name": "image", "status": "completed", "conclusion": "skipped"}
                ]}),
                "image"
            ),
            Checks::Pending
        );
        // `skipped` when an upstream job failed fails immediately instead of waiting.
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {"id": 33, "name": "rust", "status": "completed", "conclusion": "failure"},
                    {"id": 34, "name": "image", "status": "completed", "conclusion": "skipped"}
                ]}),
                "image"
            ),
            Checks::Failed(vec![
                "image (skipped)".to_owned(),
                "rust (failure)".to_owned()
            ])
        );
        // Newer scheduled no-op `skipped` run must NOT shadow an earlier passing `image` check
        // on the same immutable commit, including across `--paginate --slurp` pages.
        assert_eq!(
            parse_commit_check_runs(
                &json!([
                    {"check_runs": [
                        {"id": 100, "name": "image", "status": "completed", "conclusion": "success"}
                    ]},
                    {"check_runs": [
                        {"id": 200, "name": "image", "status": "completed", "conclusion": "skipped"}
                    ]}
                ]),
                "image"
            ),
            Checks::Passed
        );
        // Stuck `in_progress` check runs with terminal conclusions (and completed_at) are
        // classified by their conclusion rather than remaining Pending forever.
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {
                        "id": 300,
                        "name": "image",
                        "status": "in_progress",
                        "conclusion": "success",
                        "completed_at": "2027-01-01T12:02:56Z"
                    }
                ]}),
                "image"
            ),
            Checks::Passed
        );
        assert_eq!(
            parse_commit_check_runs(
                &json!({"check_runs": [
                    {
                        "id": 301,
                        "name": "rust",
                        "status": "in_progress",
                        "conclusion": "failure",
                        "completed_at": "2027-01-01T12:02:56Z"
                    },
                    {
                        "id": 302,
                        "name": "image",
                        "status": "completed",
                        "conclusion": "skipped"
                    }
                ]}),
                "image"
            ),
            Checks::Failed(vec![
                "image (skipped)".to_owned(),
                "rust (failure)".to_owned()
            ])
        );
    }

    #[test]
    fn parse_workflow_run_shas_extracts_distinct_valid_shas_newest_first() {
        let sha1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let sha2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let parsed = parse_workflow_run_shas(&json!({
            "workflow_runs": [
                {"head_sha": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
                {"head_sha": "not-a-sha"},
                {"head_sha": sha1},
                {"head_sha": sha2},
                {"head_sha": "1234567"}
            ]
        }));
        assert_eq!(parsed, vec![sha1.to_owned(), sha2.to_owned()]);
        assert!(parse_workflow_run_shas(&json!({})).is_empty());
    }

    #[test]
    fn parse_pull_request_list_parses_draft_pr_and_handles_empty_array() {
        assert_eq!(parse_pull_request_list(&json!([])).unwrap(), None);
        let pr = parse_pull_request_list(&json!([{
            "url": "https://github.com/syz51/agent-board/pull/555",
            "state": "OPEN",
            "isDraft": true,
            "baseRefName": "main",
            "headRefName": "task/agent-board-1040",
            "headRefOid": "1111111111111111111111111111111111111111",
            "isCrossRepository": false,
            "mergeCommit": null,
            "mergeStateStatus": "DRAFT",
            "mergeable": "MERGEABLE",
            "reviewDecision": "",
            "statusCheckRollup": []
        }]))
        .unwrap()
        .expect("expected draft PR");
        assert_eq!(pr.url, "https://github.com/syz51/agent-board/pull/555");
        assert_eq!(pr.state, PrState::Open);
        assert!(pr.draft);
        assert_eq!(pr.head_ref, "task/agent-board-1040");
        assert_eq!(pr.head_oid, "1111111111111111111111111111111111111111");
    }
}
