//! Zero-LLM deterministic runner for `RunKind::Merge` and `RunKind::Housekeeping`.
//!
//! Executes verified pull-request merges, `pr: none` / already-merged task completions,
//! gone-asker answer delivery, and away-owner task releases natively in Rust with zero LLM
//! tokens and zero agent process spawning.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use board_proto::{
    AgentId, AgentSource, AgentState, AskStatus, Board, DoneTask, EVIDENCE_VALUE_CHARS_MAX,
    ErrorCode, EventType, EvidenceKind, HousekeepingAction, NewEvidence, Note, NoteKind, Run,
    RunFilter, RunKind, RunOrigin, RunState, Task, TaskDetail, TaskId, TaskStatus, Timestamp,
    UpdateTask,
};
use futures_util::future::{BoxFuture, join_all, try_join_all};
use serde_json::{Value, json};

use crate::client::{Client, error_code};
use crate::daemon::judges::{
    AFTER_MERGE_READY_NOTE, AdvanceOutcome, DispatchAskOutcome, JUDGE_NOTE,
    MERGE_REASON_ALREADY_IN_PROGRESS, MERGE_REASON_COMPUTING_MERGEABILITY, Merge, PassedPr,
    REVIEW_VOID_REREVIEW_PREFIX, ReviewVerdict, SharedPrGateOutcome, UnclearPrAction, advance_pr,
    after_merge_checks, after_merge_loop_detected, after_merge_ready_info, answer_requests_reopen,
    answer_requests_rereview, check_shared_pr_merge_gate, collect_pass_checks,
    decision_review_verdict, format_after_merge_ready_note, handle_dispatch_ask_answer,
    handle_unclear_pr, has_after_merge_ready_note_after, invalidates_review_pass,
    is_rereview_void_note, parked_in_review_at, passed_head, passed_pr, passed_summary,
    reopen_passed_task,
};
use crate::daemon::{Worker, add_note, clip_note, reopen_held_task};
use crate::gh::{Checks, Gh, PrState, PullRequest};

/// Runner kind identifier advertised to `POST /v1/dispatch/claim` and device heartbeats.
pub const DETERMINISTIC_RUNNER_KIND: &str = "deterministic";

/// Trail Rule `finding` note prefix posted when deterministic `deploy/upgrade.sh` after-merge
/// deployment fails and hands back to the LLM `AfterMerge` review judge (matches
/// `board-server/src/ops/runs.rs::DET_AFTER_MERGE_FALLBACK_PREFIX`).
pub const DET_AFTER_MERGE_FALLBACK_PREFIX: &str =
    "finding: deterministic after-merge deploy failed";

/// Trail Rule `note` prefix posted when deterministic `deploy/upgrade.sh --yes --skip-unreachable`
/// upgrades the server and reachable devices while leaving out unreachable SSH device(s)
/// (exit 3), recording the timestamp, actor, skipped host(s), and catch-up command.
pub const DET_AFTER_MERGE_SKIPPED_PREFIX: &str =
    "note: deterministic after-merge deploy skipped unreachable device(s)";

/// Trail Rule `note` prefix posted once per `review: pass` when deterministic after-merge
/// deploy waits passively for a manual `workflow_dispatch` `main` CI `image` check because
/// the repository's `ci.yml` has no automatic `push`/`schedule` trigger on `main`.
pub const DET_AFTER_MERGE_PASSIVE_WAIT_PREFIX: &str =
    "note: deterministic after-merge deploy waiting passively for manual main CI image";

/// Returns `true` when `detail.task` is currently `blocked` with an owner and its latest
/// transition into `blocked` came from `review` (e.g. a pre-merge or after-merge review
/// judge blocked the task while asking the user).
pub(crate) fn blocked_from_review(detail: &TaskDetail) -> bool {
    detail.task.status == TaskStatus::Blocked
        && detail.task.owner.is_some()
        && detail
            .history
            .iter()
            .rev()
            .find(|e| {
                e.event_type == EventType::TaskUpdated
                    && e.payload["to"].as_str() == Some("blocked")
            })
            .is_some_and(|e| e.payload["from"].as_str() == Some("review"))
}

/// Handles an answered ask filed by a gone non-owner review/after-merge judge on a task
/// moved `review -> blocked`:
/// - Writes a Trail Rule `decision` note recording the user's answer (unless `noted` is
///   already true).
/// - When the answer requests reopening (`reopen…`), voids the pass and moves the task to
///   `open` for a new worker.
/// - When the answer requests re-running review (`re-run review…`), writes an in-place
///   re-review void note and moves `blocked -> review`.
/// - Otherwise returns `blocked -> review` as `dispatch:<device>`, preserving any standing
///   `review: pass` and `AFTER_MERGE_READY_NOTE` so the server re-queues the after-merge
///   (or pre-merge) review check immediately.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resume_review_after_gone_judge_ask(
    client: &Client,
    agent: &AgentId,
    detail: &TaskDetail,
    ask_id: i64,
    asker_id: &AgentId,
    answer: &str,
    noted: &mut bool,
) -> Result<DispatchAskOutcome> {
    let task = &detail.task;
    if task.status != TaskStatus::Blocked {
        return Ok(DispatchAskOutcome::Noop(format!(
            "{} is no longer blocked",
            task.id
        )));
    }
    if detail.asks.iter().any(|a| a.status == AskStatus::Open) {
        return Ok(DispatchAskOutcome::Noop(format!(
            "{} still has another open ask",
            task.id
        )));
    }
    let reopen_for_worker = answer_requests_reopen(answer) || task.owner.is_none();
    let rereview = !reopen_for_worker && answer_requests_rereview(answer);
    if !*noted {
        let text = if reopen_for_worker {
            clip_note(format!(
                "decision: review: void. The user answered ask #{ask_id} from {asker_id}, which cannot be woken: {answer}. Setting task open for a new worker."
            ))
        } else if rereview {
            clip_note(format!(
                "{REVIEW_VOID_REREVIEW_PREFIX} The user answered ask #{ask_id} from {asker_id}, which cannot be woken: {answer}. Returning task to review for a fresh review judge."
            ))
        } else {
            clip_note(format!(
                "decision: the user answered ask #{ask_id} from {asker_id}, which cannot be woken: {answer}"
            ))
        };
        add_note(client, &task.id, agent, NoteKind::Decision, text).await?;
        *noted = true;
    }
    if reopen_for_worker {
        reopen_held_task(client, agent, task)
            .await
            .with_context(|| format!("setting {} open after ask #{ask_id}", task.id))?;
        tracing::info!(
            "{}: ask #{ask_id} from gone review judge {asker_id} answered with reopen; set open",
            task.id
        );
        return Ok(DispatchAskOutcome::Reopened);
    }
    client
        .update_task(
            &task.id,
            &UpdateTask {
                agent: Some(agent.clone().into()),
                version: task.version,
                status: Some(TaskStatus::Review),
                title: None,
                body: None,
                acceptance: None,
                priority: None,
                blockers: None,
                blocked_reason: None,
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
        .with_context(|| format!("moving {} back to review after ask #{ask_id}", task.id))?;
    tracing::info!(
        "{}: ask #{ask_id} from gone review judge {asker_id} answered; returned to review",
        task.id
    );
    Ok(DispatchAskOutcome::ResumedReview)
}

/// Trail Rule `note` prefix posted once per `review: pass` when deterministic after-merge
/// deploy defers on transient server upgrade lock contention (such as a concurrent manual
/// `deploy/upgrade.sh --yes --ci main` rollout).
pub const DET_AFTER_MERGE_LOCK_WAIT_PREFIX: &str =
    "note: deterministic after-merge deploy waiting for server upgrade lock";

/// Line prefix printed by `deploy/upgrade.sh --skip-unreachable` on stdout when one or more
/// non-server devices could not be reached over SSH (exit 3).
const SKIPPED_SUMMARY_PREFIX: &str = "left out because ssh could not connect:";

/// Maximum wall-clock timeout for a deterministic `deploy/upgrade.sh --yes <sha>` execution.
const DEPLOY_UPGRADE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// How long deterministic after-merge deploy waits for a green `main` CI `image` check
/// before falling back to an LLM `AfterMerge` judge when a repository's `ci.yml` has
/// automatic `main` triggers (`push` or `schedule`). Repositories with manual-only
/// `workflow_dispatch` `main` CI wait passively without falling back on this timer.
pub const DEPLOY_IMAGE_WAIT: chrono::TimeDelta = chrono::TimeDelta::minutes(90);

/// How long deterministic after-merge deploy retries transient server upgrade lock
/// contention (measured from the first lock-contention hit after `review: pass`) before
/// falling back to an LLM `AfterMerge` judge. Measuring from first lock contention rather
/// than from merge time keeps a task that waited hours passively for a manual batch deploy
/// from falsely falling back if it polls while `deploy/upgrade.sh --yes --ci main` is still
/// finishing its rollout.
pub const DEPLOY_LOCK_WAIT: chrono::TimeDelta = chrono::TimeDelta::minutes(30);

/// Grace period after sending `SIGTERM` to `deploy/upgrade.sh`'s process group on timeout so
/// its `EXIT`/`TERM` trap can release the server upgrade lock before falling back to `SIGKILL`.
const DEPLOY_UPGRADE_TERM_GRACE: Duration = Duration::from_secs(15);

/// Returns `true` when `deploy/upgrade.sh` output indicates transient server upgrade lock
/// acquisition contention rather than a permanent deploy or unlock error.
fn is_upgrade_lock_contention(output: &str) -> bool {
    let lower = output.to_ascii_lowercase();
    if lower.contains("could not release the lock") {
        return false;
    }
    lower.contains("could not take the upgrade lock")
        || (lower.contains(" holds ") && lower.contains("agent-board-upgrade.lock"))
}

/// Single source of truth for matching standard mechanical `deploy/upgrade.sh --yes`
/// `after merge:` checks, shared with `board-server`.
pub use board_server::is_standard_upgrade_deploy_check;

/// Returns `true` when `checks` is non-empty and EVERY listed `after merge:` check is a
/// standard mechanical `deploy/upgrade.sh` deploy eligible for `DeterministicRunner`.
pub fn is_standard_upgrade_deploy_checks(checks: &[String]) -> bool {
    !checks.is_empty() && checks.iter().all(|c| is_standard_upgrade_deploy_check(c))
}

/// Whether a dispatcher (`dispatch:*`) has already posted a deterministic after-merge
/// fallback finding note on `detail` after `pass_id`.
pub(crate) fn has_det_after_merge_fallback_note_after(detail: &TaskDetail, pass_id: i64) -> bool {
    detail.notes.iter().any(|n| {
        n.id > pass_id
            && n.agent.source() == AgentSource::Dispatch
            && n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX)
    })
}

/// Whether a dispatcher (`dispatch:*`) has already posted a deterministic after-merge
/// passive-wait Trail Rule note on `detail` after `pass_id`.
fn has_passive_deploy_wait_note_after(detail: &TaskDetail, pass_id: i64) -> bool {
    detail.notes.iter().any(|n| {
        n.id > pass_id
            && n.agent.source() == AgentSource::Dispatch
            && n.text.starts_with(DET_AFTER_MERGE_PASSIVE_WAIT_PREFIX)
    })
}

/// Timestamp of the first deterministic after-merge lock-wait Trail Rule note posted by a
/// dispatcher (`dispatch:*`) on `detail` after `pass_id`, if any.
fn first_lock_wait_note_after(detail: &TaskDetail, pass_id: i64) -> Option<Timestamp> {
    detail
        .notes
        .iter()
        .find(|n| {
            n.id > pass_id
                && n.agent.source() == AgentSource::Dispatch
                && n.text.starts_with(DET_AFTER_MERGE_LOCK_WAIT_PREFIX)
        })
        .map(|n| n.at)
}

/// How the target repository triggers `main` builds of `.github/workflows/ci.yml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MainCiTriggerMode {
    /// `ci.yml` declares an automatic `main` trigger (`push` or `schedule`), or could not be
    /// inspected; pending `image` checks fall back to the LLM `AfterMerge` judge after
    /// `DEPLOY_IMAGE_WAIT` (90m single / 180m train).
    Automatic,
    /// `ci.yml` declares `workflow_dispatch` (or `repository_dispatch`) with no `push` or
    /// `schedule` trigger; pending `image` checks wait passively for a manual batch deploy
    /// without timing out into an LLM `AfterMerge` fallback.
    ManualOnly,
}

fn strip_yaml_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
        } else if in_double {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
        } else {
            match b {
                b'\'' => in_single = true,
                b'"' => in_double = true,
                b'#' if i == 0 || matches!(bytes[i - 1], b' ' | b'\t') => {
                    return &line[..i];
                }
                _ => {}
            }
        }
        i += 1;
    }
    line
}

fn unquote_yaml_token(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('\'') && trimmed.ends_with('\''))
            || (trimmed.starts_with('"') && trimmed.ends_with('"')))
    {
        trimmed[1..trimmed.len() - 1].trim()
    } else {
        trimmed
    }
}

fn flow_delimiters_balanced(text: &str, open: u8, close: u8) -> bool {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut seen_open = false;
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
        } else if in_double {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
        } else if b == b'\'' {
            in_single = true;
        } else if b == b'"' {
            in_double = true;
        } else if b == open {
            seen_open = true;
            depth += 1;
        } else if b == close {
            depth = depth.saturating_sub(1);
            if seen_open && depth == 0 {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn parse_flow_mapping_keys(flow: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut key_start: Option<usize> = None;
    let bytes = flow.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'{' => {
                depth += 1;
                if depth == 1 {
                    key_start = Some(i + 1);
                }
            }
            b'[' => depth += 1,
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    break;
                }
            }
            b':' if depth == 1 => {
                if let Some(start) = key_start.take() {
                    let key = unquote_yaml_token(&flow[start..i]);
                    if !key.is_empty() {
                        keys.push(key.to_ascii_lowercase());
                    }
                }
            }
            b',' if depth == 1 => {
                key_start = Some(i + 1);
            }
            _ => {}
        }
        i += 1;
    }
    keys
}

/// Classifies a GitHub Actions workflow YAML (`ci.yml`) by its top-level `on:` triggers.
/// Returns [`MainCiTriggerMode::ManualOnly`] when `on:` declares manual dispatch
/// (`workflow_dispatch` or `repository_dispatch`) and neither `push` nor `schedule`.
fn classify_workflow_main_ci_mode(yaml: &str) -> MainCiTriggerMode {
    let lines: Vec<&str> = yaml.lines().collect();
    let mut triggers: Vec<String> = Vec::new();
    let mut idx = 0usize;
    while idx < lines.len() {
        let cleaned = strip_yaml_comment(lines[idx]);
        let trimmed = cleaned.trim();
        if trimmed.is_empty() || trimmed == "---" || trimmed == "..." {
            idx += 1;
            continue;
        }
        let indent = cleaned.bytes().take_while(|&b| b == b' ').count();
        if indent != 0 {
            idx += 1;
            continue;
        }
        let Some((raw_key, rest)) = cleaned.split_once(':') else {
            idx += 1;
            continue;
        };
        if !unquote_yaml_token(raw_key).eq_ignore_ascii_case("on") {
            idx += 1;
            continue;
        }
        let rest = rest.trim();
        if !rest.is_empty() {
            if rest.starts_with('[') {
                let mut combined = rest.to_owned();
                let mut j = idx + 1;
                while !flow_delimiters_balanced(&combined, b'[', b']') && j < lines.len() {
                    combined.push(' ');
                    combined.push_str(strip_yaml_comment(lines[j]).trim());
                    j += 1;
                }
                if let Some(end) = combined.rfind(']') {
                    for item in combined[1..end].split(',') {
                        let tok = unquote_yaml_token(item);
                        if !tok.is_empty() {
                            triggers.push(tok.to_ascii_lowercase());
                        }
                    }
                }
            } else if rest.starts_with('{') {
                let mut combined = rest.to_owned();
                let mut j = idx + 1;
                while !flow_delimiters_balanced(&combined, b'{', b'}') && j < lines.len() {
                    combined.push(' ');
                    combined.push_str(strip_yaml_comment(lines[j]).trim());
                    j += 1;
                }
                triggers.extend(parse_flow_mapping_keys(&combined));
            } else {
                let tok = unquote_yaml_token(rest);
                if !tok.is_empty() {
                    triggers.push(tok.to_ascii_lowercase());
                }
            }
        } else {
            let mut child_indent: Option<usize> = None;
            for line in &lines[idx + 1..] {
                let c = strip_yaml_comment(line);
                let t = c.trim();
                if t.is_empty() {
                    continue;
                }
                if t == "---" || t == "..." {
                    break;
                }
                let ind = c.bytes().take_while(|&b| b == b' ').count();
                let is_seq_item = t.starts_with("- ") || t == "-";
                match child_indent {
                    None => {
                        if ind == 0 && !is_seq_item {
                            break;
                        }
                        child_indent = Some(ind);
                    }
                    Some(ci) => {
                        if ind < ci || (ind == 0 && !is_seq_item) {
                            break;
                        }
                        if ind > ci {
                            continue;
                        }
                    }
                }
                if let Some(item) = t.strip_prefix("- ") {
                    let item = item.trim();
                    let tok = item.split_once(':').map_or(item, |(k, _)| k);
                    let tok = unquote_yaml_token(tok);
                    if !tok.is_empty() {
                        triggers.push(tok.to_ascii_lowercase());
                    }
                } else if let Some((k, _)) = t.split_once(':') {
                    let tok = unquote_yaml_token(k);
                    if !tok.is_empty() {
                        triggers.push(tok.to_ascii_lowercase());
                    }
                }
            }
        }
        break;
    }

    if triggers.is_empty() {
        return MainCiTriggerMode::Automatic;
    }
    if triggers.iter().any(|t| t == "push" || t == "schedule") {
        return MainCiTriggerMode::Automatic;
    }
    if triggers
        .iter()
        .any(|t| t == "workflow_dispatch" || t == "repository_dispatch")
    {
        MainCiTriggerMode::ManualOnly
    } else {
        MainCiTriggerMode::Automatic
    }
}

/// Reads `.github/workflows/ci.yml` (preferring `origin/main` in git checkouts after fetch,
/// falling back to the local working tree) and classifies whether `main` CI is automatic or
/// manual-only (`workflow_dispatch`).
async fn detect_main_ci_trigger_mode(project: &Path, is_git_repo: bool) -> MainCiTriggerMode {
    const WORKFLOW_PATHS: [&str; 2] = [".github/workflows/ci.yml", ".github/workflows/ci.yaml"];
    if is_git_repo {
        for rel in WORKFLOW_PATHS {
            let spec = format!("origin/main:{rel}");
            if let Ok(out) = tokio::process::Command::new("git")
                .args(["show", &spec])
                .current_dir(project)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .output()
                .await
                && out.status.success()
            {
                let yaml = String::from_utf8_lossy(&out.stdout);
                return classify_workflow_main_ci_mode(&yaml);
            }
        }
    }
    for rel in WORKFLOW_PATHS {
        if let Ok(yaml) = tokio::fs::read_to_string(project.join(rel)).await {
            return classify_workflow_main_ci_mode(&yaml);
        }
    }
    MainCiTriggerMode::Automatic
}

fn format_passive_deploy_wait_note(
    now: Timestamp,
    agent: &AgentId,
    sha: &str,
    ready_at: Timestamp,
    left_checks: &[String],
) -> String {
    let waited_mins = (now - ready_at).num_minutes().max(0);
    let checks = if left_checks.is_empty() {
        "deploy/upgrade.sh --yes".to_owned()
    } else {
        left_checks.join("; ")
    };
    clip_note(format!(
        "{DET_AFTER_MERGE_PASSIVE_WAIT_PREFIX} covering {sha} at {} by {agent} \
         (waited {waited_mins}m; `.github/workflows/ci.yml` has no automatic `push`/`schedule` \
         trigger on `main`; left: {checks}). Run `deploy/upgrade.sh --yes --ci main` when ready \
         for a batch deploy; the next poll will verify `--at-least` and close this task without \
         LLM fallback.",
        now.to_rfc3339()
    ))
}

fn format_lock_wait_note(
    now: Timestamp,
    agent: &AgentId,
    sha: &str,
    check_cmd: &str,
    tail: &str,
) -> String {
    clip_note(format!(
        "{DET_AFTER_MERGE_LOCK_WAIT_PREFIX} at {} by {agent} for {sha} \
         (command: `{check_cmd}`; retrying up to {}m before LLM fallback): {tail}",
        now.to_rfc3339(),
        DEPLOY_LOCK_WAIT.num_minutes()
    ))
}

fn image_wait_deferred_reason(mode: MainCiTriggerMode, sha: &str, is_train: bool) -> String {
    match (mode, is_train) {
        (MainCiTriggerMode::ManualOnly, true) => format!(
            "waiting passively for manual main CI `image` job on deploy train tip {sha} (ci.yml has no automatic main trigger)"
        ),
        (MainCiTriggerMode::ManualOnly, false) => format!(
            "waiting passively for manual main CI `image` job on {sha} (ci.yml has no automatic main trigger)"
        ),
        (MainCiTriggerMode::Automatic, true) => {
            format!("waiting for main CI `image` job on deploy train tip {sha}")
        }
        (MainCiTriggerMode::Automatic, false) => {
            format!("waiting for main CI `image` job on {sha}")
        }
    }
}

/// Output of one deterministic `deploy/upgrade.sh --yes <sha>` execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpgradeRunOutput {
    pub exit_code: i32,
    pub output_tail: String,
}

/// Injectable executor for `deploy/upgrade.sh --yes <sha>` so deterministic after-merge
/// deploy behavior is cleanly unit-testable without running real SSH upgrades.
pub trait UpgradeDeployer: Send + Sync {
    fn run_upgrade<'a>(
        &'a self,
        project: &'a Path,
        sha: &'a str,
    ) -> BoxFuture<'a, Result<UpgradeRunOutput>>;
}

/// Production [`UpgradeDeployer`] invoking
/// `<project>/deploy/upgrade.sh --yes --skip-unreachable --no-restart-local --at-least <sha>`.
///
/// Passing `--skip-unreachable` lets `upgrade.sh` upgrade the server and reachable devices
/// when a secondary device is asleep/offline over SSH (exiting 3 with the skipped host list
/// and catch-up command, while server or non-SSH device failures still exit 1).
///
/// Passing `--no-restart-local` prevents `upgrade.sh` from killing the calling `board watch`
/// daemon mid-run before `DeterministicRunner` finishes `task_done` and marks the run
/// `succeeded`. The daemon triggers a detached graceful self-restart afterwards when the
/// installed binary commit actually changed. Passing `--at-least` lets `upgrade.sh` succeed
/// without downgrading when every configured host already runs a `main` descendant of `<sha>`.
#[derive(Debug, Clone, Default)]
pub struct RealUpgradeDeployer;

fn tail_chars(text: &str, max_chars: usize) -> String {
    text.chars()
        .rev()
        .take(max_chars)
        .collect::<String>()
        .chars()
        .rev()
        .collect()
}

/// Parsed summary of a `deploy/upgrade.sh --yes --skip-unreachable <sha>` exit-3 run where
/// the server and reachable devices upgraded while one or more non-server devices could not
/// be reached over SSH.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SkippedUpgradeInfo {
    skipped_hosts: Vec<String>,
    catch_up_command: String,
}

fn push_unique_host(hosts: &mut Vec<String>, candidate: &str) {
    let host = candidate.trim().trim_end_matches('.');
    if !host.is_empty() && !hosts.iter().any(|h| h == host) {
        hosts.push(host.to_owned());
    }
}

fn parse_skipped_upgrade_output(output: &str, sha: &str) -> SkippedUpgradeInfo {
    let mut skipped_hosts = Vec::new();
    let mut catch_up_command = String::new();

    if let Some(line) = output
        .lines()
        .rev()
        .find(|line| line.trim_start().starts_with(SKIPPED_SUMMARY_PREFIX))
    {
        let rest = line
            .trim_start()
            .strip_prefix(SKIPPED_SUMMARY_PREFIX)
            .unwrap_or("")
            .trim();
        let hosts_part = if let Some((hosts, cmd)) = rest.split_once(". Once they answer, run:") {
            let cmd = cmd.trim();
            if !cmd.is_empty() {
                catch_up_command = cmd.to_owned();
            }
            hosts
        } else {
            rest.trim_end_matches('.')
        };
        for host in hosts_part.split_ascii_whitespace() {
            push_unique_host(&mut skipped_hosts, host);
        }
    }

    if skipped_hosts.is_empty() {
        for line in output.lines() {
            let trimmed = line.trim();
            if let Some(prefix) = trimmed.strip_suffix(": left out (ssh could not connect)") {
                let host = prefix.strip_prefix("device ").unwrap_or(prefix).trim();
                push_unique_host(&mut skipped_hosts, host);
            } else if let Some(rest) = trimmed.strip_prefix("upgrade: ssh could not connect to ")
                && let Some(host) = rest.split_ascii_whitespace().next()
            {
                push_unique_host(&mut skipped_hosts, host);
            }
        }
    }

    if catch_up_command.is_empty() {
        catch_up_command = format!("deploy/upgrade.sh --yes {sha}");
    }

    SkippedUpgradeInfo {
        skipped_hosts,
        catch_up_command,
    }
}

fn format_skipped_hosts(hosts: &[String]) -> String {
    if hosts.is_empty() {
        "unknown (see deploy output)".to_owned()
    } else {
        hosts.join(", ")
    }
}

fn format_skipped_deploy_trail_note(
    now: Timestamp,
    agent: &AgentId,
    sha: &str,
    train_ids: Option<&[String]>,
    info: &SkippedUpgradeInfo,
) -> String {
    let hosts = format_skipped_hosts(&info.skipped_hosts);
    let scope = match train_ids {
        Some(ids) => format!("train [{}] at {sha}", ids.join(", ")),
        None => format!("commit {sha}"),
    };
    clip_note(format!(
        "{DET_AFTER_MERGE_SKIPPED_PREFIX} ({hosts}) at {} by {agent} for {scope}: \
         server and reachable devices upgraded (deploy/upgrade.sh --yes --skip-unreachable {sha} \
         exited 3; {} skipped host(s)). Catch-up once awake: {}",
        now.to_rfc3339(),
        info.skipped_hosts.len(),
        info.catch_up_command,
    ))
}

impl RealUpgradeDeployer {
    async fn run_script(
        script: &Path,
        project: &Path,
        args: &[&str],
    ) -> Result<(i32, String, String)> {
        Self::run_script_with_timeout(
            script,
            project,
            args,
            DEPLOY_UPGRADE_TIMEOUT,
            DEPLOY_UPGRADE_TERM_GRACE,
        )
        .await
    }

    async fn run_script_with_timeout(
        script: &Path,
        project: &Path,
        args: &[&str],
        timeout: Duration,
        term_grace: Duration,
    ) -> Result<(i32, String, String)> {
        Self::run_script_with_timeout_trigger(
            script,
            project,
            args,
            timeout,
            async move { tokio::time::sleep(timeout).await },
            term_grace,
        )
        .await
    }

    async fn run_script_with_timeout_trigger<F>(
        script: &Path,
        project: &Path,
        args: &[&str],
        timeout: Duration,
        timeout_trigger: F,
        term_grace: Duration,
    ) -> Result<(i32, String, String)>
    where
        F: Future<Output = ()>,
    {
        use tokio::io::AsyncReadExt as _;

        let joined = args.join(" ");
        let mut cmd = tokio::process::Command::new(script);
        cmd.args(args)
            .current_dir(project)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawning {} {joined}", script.display()))?;
        #[cfg(unix)]
        struct ProcessGroupGuard {
            pgid: Option<rustix::process::Pid>,
            armed: bool,
        }
        #[cfg(unix)]
        impl Drop for ProcessGroupGuard {
            fn drop(&mut self) {
                if self.armed
                    && let Some(pgid) = self.pgid
                {
                    let _ =
                        rustix::process::kill_process_group(pgid, rustix::process::Signal::TERM);
                }
            }
        }
        #[cfg(unix)]
        let pgid = child
            .id()
            .and_then(|raw| i32::try_from(raw).ok())
            .and_then(rustix::process::Pid::from_raw);
        #[cfg(unix)]
        let mut pg_guard = ProcessGroupGuard { pgid, armed: true };
        let mut stdout_pipe = child.stdout.take();
        let mut stderr_pipe = child.stderr.take();
        let stdout_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(ref mut out) = stdout_pipe {
                let _ = out.read_to_end(&mut buf).await;
            }
            buf
        });
        let stderr_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(ref mut err) = stderr_pipe {
                let _ = err.read_to_end(&mut buf).await;
            }
            buf
        });

        let status = tokio::select! {
            biased;
            res = child.wait() => {
                #[cfg(unix)]
                {
                    pg_guard.armed = false;
                }
                res.context("waiting for deploy/upgrade.sh")?
            }
            () = timeout_trigger => {
                // Gracefully signal the entire process group with SIGTERM first so
                // `deploy/upgrade.sh`'s trap releases the server lock and cleans up child SSH
                // processes instead of leaking `/opt/agent-board/.git/agent-board-upgrade.lock`.
                #[cfg(unix)]
                if let Some(pgid) = pgid {
                    let _ =
                        rustix::process::kill_process_group(pgid, rustix::process::Signal::TERM);
                }
                #[cfg(not(unix))]
                {
                    let _ = child.start_kill();
                }

                if tokio::time::timeout(term_grace, child.wait())
                    .await
                    .is_err()
                {
                    #[cfg(unix)]
                    if let Some(pgid) = pgid {
                        let _ = rustix::process::kill_process_group(
                            pgid,
                            rustix::process::Signal::KILL,
                        );
                    }
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                }
                #[cfg(unix)]
                {
                    pg_guard.armed = false;
                }
                stdout_task.abort();
                stderr_task.abort();
                bail!(
                    "deploy/upgrade.sh {joined} timed out after {}s",
                    timeout.as_secs()
                );
            }
        };

        let stdout_bytes = stdout_task.await.unwrap_or_default();
        let stderr_bytes = stderr_task.await.unwrap_or_default();
        let exit_code = status.code().unwrap_or(-1);
        let stdout = String::from_utf8_lossy(&stdout_bytes);
        let stderr = String::from_utf8_lossy(&stderr_bytes);
        let combined = format!("{stdout}\n{stderr}");
        let output_tail = if exit_code == 3 {
            // On exit 3 (`--skip-unreachable`), `deploy/upgrade.sh` prints the `done:`
            // summary and `left out because ssh could not connect: ...` line to stdout
            // while `cargo install` can emit large progress logs to stderr. Preserve the
            // stdout summary so skipped hosts and the catch-up command are never truncated
            // by stderr noise.
            let trimmed = stdout.trim();
            if trimmed.is_empty() {
                tail_chars(stderr.trim(), 600)
            } else if let Some(summary_line) = trimmed
                .lines()
                .rev()
                .find(|line| line.trim_start().starts_with(SKIPPED_SUMMARY_PREFIX))
                && summary_line.chars().count() > 600
            {
                summary_line.trim().to_owned()
            } else {
                tail_chars(trimmed, 600)
            }
        } else if exit_code == 0
            && let Some(satisfied_line) = stdout
                .lines()
                .rev()
                .map(str::trim)
                .find(|line| line.starts_with(UPGRADE_ALREADY_SATISFIED_PREFIX))
        {
            // Preserve stdout's `already satisfied (--at-least): ...` line even when stderr
            // contains SSH banners or warnings.
            satisfied_line.to_owned()
        } else {
            tail_chars(combined.trim(), 400)
        };
        Ok((exit_code, combined, output_tail))
    }
}

impl UpgradeDeployer for RealUpgradeDeployer {
    fn run_upgrade<'a>(
        &'a self,
        project: &'a Path,
        sha: &'a str,
    ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
        Box::pin(async move {
            let script = project.join("deploy/upgrade.sh");
            if !script.is_file() {
                bail!("deploy script {} not found", script.display());
            }
            let (mut exit_code, combined, mut output_tail) = Self::run_script(
                &script,
                project,
                &[
                    "--yes",
                    "--skip-unreachable",
                    "--no-restart-local",
                    "--at-least",
                    sha,
                ],
            )
            .await?;
            // Backward compatibility: if the local checkout's `deploy/upgrade.sh` predates
            // `--at-least`, retry once without it so normal upgrades still succeed.
            if exit_code != 0 && combined.contains("unknown option --at-least") {
                let (fallback_code, _, fallback_tail) = Self::run_script(
                    &script,
                    project,
                    &["--yes", "--skip-unreachable", "--no-restart-local", sha],
                )
                .await?;
                exit_code = fallback_code;
                output_tail = fallback_tail;
            }
            Ok(UpgradeRunOutput {
                exit_code,
                output_tail,
            })
        })
    }
}

/// Output prefix emitted by `deploy/upgrade.sh --at-least` when every configured host already
/// runs the target commit or a newer `main` descendant (with at least one host strictly ahead).
const UPGRADE_ALREADY_SATISFIED_PREFIX: &str = "already satisfied (--at-least):";

#[derive(Debug, Clone, PartialEq, Eq)]
struct AlreadySatisfiedDeploy {
    /// Full 40-character commit SHA when every configured host runs the same `main` descendant.
    deployed_sha: Option<String>,
    /// Per-host revision summary (`server=<sha12> ...`) when hosts run distinct `main` commits.
    hosts_summary: Option<String>,
    /// Verbatim summary line from `deploy/upgrade.sh --at-least`.
    detail: String,
}

fn parse_already_satisfied_deploy(output_tail: &str) -> Option<AlreadySatisfiedDeploy> {
    let line = output_tail
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| l.starts_with(UPGRADE_ALREADY_SATISFIED_PREFIX))?;
    let rest = line[UPGRADE_ALREADY_SATISFIED_PREFIX.len()..].trim();
    let deployed_sha = rest
        .strip_prefix("every host runs ")
        .and_then(|s| s.split_ascii_whitespace().next())
        .filter(|tok| is_full_hex_sha(tok))
        .map(str::to_owned);
    let hosts_summary = if deployed_sha.is_none() {
        rest.split_once("git merge-base --is-ancestor; ")
            .and_then(|(_, after)| after.strip_suffix(')').or(Some(after)))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    } else {
        None
    };
    Some(AlreadySatisfiedDeploy {
        deployed_sha,
        hosts_summary,
        detail: line.to_owned(),
    })
}

fn clip_evidence_value(value: String) -> String {
    if value.chars().count() <= EVIDENCE_VALUE_CHARS_MAX {
        return value;
    }
    let mut clipped: String = value
        .chars()
        .take(EVIDENCE_VALUE_CHARS_MAX.saturating_sub(1))
        .collect();
    clipped.push('…');
    clipped
}

/// Builds the check evidence entries and trailing `review: pass.` decision note for a
/// successful `deploy/upgrade.sh` invocation (exit 0 or exit 3 with `--skip-unreachable`),
/// distinguishing normal upgrades, skipped-unreachable deploys, and the `--at-least`
/// already-newer-descendant path.
#[allow(clippy::too_many_arguments)]
fn build_upgrade_success_records(
    target_sha: &str,
    task_sha: &str,
    pr_url: Option<&str>,
    train_len: Option<usize>,
    check_cmd: &str,
    exit_code: i32,
    skipped: Option<&SkippedUpgradeInfo>,
    output_tail: &str,
) -> (Vec<NewEvidence>, String) {
    let pr_line = match pr_url {
        Some(url) => format!("pr: {url}"),
        None => "pr: none".to_owned(),
    };
    if exit_code == 0
        && let Some(satisfied) = parse_already_satisfied_deploy(output_tail)
    {
        let upgrade_cmd = format!("deploy/upgrade.sh --yes --at-least {target_sha}");
        let (ancestry_cmd, deployed_desc) = if let Some(ref deployed) = satisfied.deployed_sha {
            (
                format!("git merge-base --is-ancestor {target_sha} {deployed}"),
                deployed.clone(),
            )
        } else if let Some(ref hosts) = satisfied.hosts_summary {
            (
                clip_evidence_value(format!(
                    "git merge-base --is-ancestor {target_sha} (hosts on main: {hosts})"
                )),
                hosts.clone(),
            )
        } else {
            (
                clip_evidence_value(format!(
                    "git merge-base --is-ancestor {target_sha} ({})",
                    satisfied.detail
                )),
                satisfied.detail.clone(),
            )
        };
        let checks = vec![
            NewEvidence {
                kind: EvidenceKind::Check,
                value: upgrade_cmd.clone(),
                exit_code: Some(0),
            },
            NewEvidence {
                kind: EvidenceKind::Check,
                value: ancestry_cmd.clone(),
                exit_code: Some(0),
            },
        ];
        let header = match train_len {
            Some(covered_len) => format!(
                "review: pass. {covered_len}-task deploy train at {target_sha} (commit {task_sha}) is already deployed via newer main build ({deployed_desc})."
            ),
            None => format!(
                "review: pass. Merged commit {target_sha} is already deployed via newer main build ({deployed_desc})."
            ),
        };
        let pass_text = clip_note(format!(
            "{header}\n\
             check: {upgrade_cmd} => 0\n\
             check: {ancestry_cmd} => 0\n\
             {pr_line}"
        ));
        return (checks, pass_text);
    }

    let checks = vec![NewEvidence {
        kind: EvidenceKind::Check,
        value: check_cmd.to_owned(),
        exit_code: Some(exit_code),
    }];
    let pass_text = match (train_len, skipped) {
        (Some(covered_len), Some(info)) => {
            let hosts = format_skipped_hosts(&info.skipped_hosts);
            clip_note(format!(
                "review: pass. Deployed in {covered_len}-task deploy train at {target_sha} \
                 (commit {task_sha}) to server and reachable devices \
                 (skipped unreachable SSH device(s): {hosts}; catch-up: {}).\n\
                 check: {check_cmd} => 3\n\
                 {pr_line}",
                info.catch_up_command
            ))
        }
        (Some(covered_len), None) => clip_note(format!(
            "review: pass. Deployed in {covered_len}-task deploy train at {target_sha} (commit {task_sha}).\n\
             check: {check_cmd} => 0\n\
             {pr_line}"
        )),
        (None, Some(info)) => {
            let hosts = format_skipped_hosts(&info.skipped_hosts);
            clip_note(format!(
                "review: pass. Deployed merged commit {target_sha} to server and reachable devices \
                 via deterministic after-merge runner (skipped unreachable SSH device(s): {hosts}; \
                 catch-up: {}).\n\
                 check: {check_cmd} => 3\n\
                 {pr_line}",
                info.catch_up_command
            ))
        }
        (None, None) => clip_note(format!(
            "review: pass. Deployed merged commit {target_sha} via deterministic after-merge runner.\n\
             check: {check_cmd} => 0\n\
             {pr_line}"
        )),
    };
    (checks, pass_text)
}

fn non_empty_trimmed(s: &str) -> Option<String> {
    let trimmed = s.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn is_after_merge_deploy_deferred_reason(reason: &str) -> bool {
    reason.contains("main CI `image` job") || reason.starts_with("server upgrade lock is busy")
}

fn is_full_hex_sha(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

async fn git_is_ancestor(project: &Path, ancestor: &str, descendant: &str) -> bool {
    tokio::process::Command::new("git")
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .current_dir(project)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success())
}

async fn git_rev_parse_ref(project: &Path, reference: &str) -> Option<String> {
    let out = tokio::process::Command::new("git")
        .args(["rev-parse", "--verify", "--quiet", reference])
        .current_dir(project)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8_lossy(&out.stdout)
        .trim()
        .to_ascii_lowercase();
    is_full_hex_sha(&sha).then_some(sha)
}

fn is_only_cancelled_or_skipped(names: &[String]) -> bool {
    !names.is_empty()
        && names.iter().all(|n| {
            let lower = n.to_ascii_lowercase();
            lower.ends_with("(cancelled)") || lower.ends_with("(skipped)")
        })
}

enum ImageCheckOutcome {
    /// A verified green `image` check exists on the returned commit SHA (either `target_sha`
    /// itself or a strict descendant on `origin/main`).
    Ready(String),
    /// Waiting for `main` CI `image` on `target_sha` or a newer scheduled `origin/main` build.
    Pending,
    /// `main` CI `image` failed on `target_sha` with no green descendant on `origin/main`.
    Failed(Vec<String>),
    /// Reading `image` status from GitHub failed.
    Error(anyhow::Error),
}

/// Per-poll cache for resolving deployable green `image` commits across a deploy train so
/// `recent_successful_workflow_shas`, `origin/main`, and each unique SHA's `commit_check_status`
/// are queried at most once per poll even on 10-task trains.
struct DeployImageResolver<'a> {
    gh: &'a dyn Gh,
    project: &'a Path,
    is_git_repo: bool,
    workflow_candidates: Option<Vec<String>>,
    origin_main: Option<Option<String>>,
    status_cache: BTreeMap<String, Checks>,
}

impl<'a> DeployImageResolver<'a> {
    fn new(gh: &'a dyn Gh, project: &'a Path, is_git_repo: bool) -> Self {
        Self {
            gh,
            project,
            is_git_repo,
            workflow_candidates: None,
            origin_main: None,
            status_cache: BTreeMap::new(),
        }
    }

    async fn check_status(&mut self, pr_url: Option<&str>, sha: &str) -> Result<Checks> {
        if let Some(cached) = self.status_cache.get(sha) {
            return Ok(cached.clone());
        }
        let status = self
            .gh
            .commit_check_status(self.project, pr_url, sha, "image")
            .await?;
        self.status_cache.insert(sha.to_owned(), status.clone());
        Ok(status)
    }

    async fn load_main_candidates(&mut self, pr_url: Option<&str>) -> (&[String], Option<&str>) {
        if self.origin_main.is_none() {
            let head = git_rev_parse_ref(self.project, "origin/main").await;
            self.origin_main = Some(head);
        }
        if self.workflow_candidates.is_none() {
            let mut candidates = self
                .gh
                .recent_successful_workflow_shas(self.project, pr_url, "ci.yml", "main")
                .await
                .unwrap_or_default();
            if let Some(Some(ref head)) = self.origin_main
                && !candidates.iter().any(|s| s == head)
            {
                candidates.push(head.clone());
            }
            self.workflow_candidates = Some(candidates);
        }
        let candidates = self.workflow_candidates.as_deref().unwrap_or(&[]);
        let head = self.origin_main.as_ref().and_then(|o| o.as_deref());
        (candidates, head)
    }

    /// Checks whether `target_sha` (or, when `is_git_repo`, a newer strict descendant on
    /// `origin/main` from scheduled/dispatched `ci.yml` runs) already has a passing `image` check.
    ///
    /// When `target_sha` itself was superseded on `origin/main` and its check runs were only
    /// `cancelled`/`skipped`, treats it as [`ImageCheckOutcome::Pending`] so the deploy train
    /// waits for the newer `origin/main` scheduled image instead of falsely falling back to an
    /// LLM judge.
    async fn resolve(&mut self, pr_url: Option<&str>, target_sha: &str) -> ImageCheckOutcome {
        let direct = self.check_status(pr_url, target_sha).await;
        if matches!(direct, Ok(Checks::Passed)) {
            return ImageCheckOutcome::Ready(target_sha.to_owned());
        }

        let mut origin_main: Option<String> = None;
        if self.is_git_repo {
            let (candidates_slice, head_opt) = self.load_main_candidates(pr_url).await;
            let candidates: Vec<String> = candidates_slice.to_vec();
            origin_main = head_opt.map(str::to_owned);
            for candidate in candidates {
                if candidate == target_sha || !is_full_hex_sha(&candidate) {
                    continue;
                }
                if !git_is_ancestor(self.project, target_sha, &candidate).await {
                    continue;
                }
                if matches!(
                    self.check_status(pr_url, &candidate).await,
                    Ok(Checks::Passed)
                ) {
                    return ImageCheckOutcome::Ready(candidate);
                }
            }
        }

        match direct {
            Ok(Checks::Passed) => unreachable!("returned above"),
            Ok(Checks::Pending) => ImageCheckOutcome::Pending,
            Ok(Checks::Failed(names)) => {
                if is_only_cancelled_or_skipped(&names)
                    && let Some(ref head) = origin_main
                    && head != target_sha
                    && git_is_ancestor(self.project, target_sha, head).await
                {
                    return ImageCheckOutcome::Pending;
                }
                ImageCheckOutcome::Failed(names)
            }
            Err(err) => ImageCheckOutcome::Error(err),
        }
    }
}

/// Picks the index of the newest descendant commit in `shas` (ordered oldest-to-newest by
/// `ready_at`). When multiple entries share the tip SHA, keeps the highest-index (newest)
/// entry so its `pr_url` is preserved.
async fn select_deploy_train_tip(project: &Path, shas: &[&str]) -> usize {
    let mut tip_idx = shas.len() - 1;
    if shas.len() <= 1 {
        return tip_idx;
    }
    let initial_sha = shas[tip_idx];
    let checks = join_all((0..tip_idx).map(|idx| {
        let candidate_sha = shas[idx];
        async move {
            if candidate_sha == initial_sha {
                (idx, false)
            } else {
                (
                    idx,
                    git_is_ancestor(project, initial_sha, candidate_sha).await,
                )
            }
        }
    }))
    .await;
    let descendants: Vec<usize> = checks
        .into_iter()
        .filter_map(|(idx, is_desc)| is_desc.then_some(idx))
        .collect();
    if let Some(&first_desc) = descendants.first() {
        tip_idx = first_desc;
        for &idx in &descendants[1..] {
            if shas[tip_idx] == shas[idx]
                || git_is_ancestor(project, shas[tip_idx], shas[idx]).await
            {
                tip_idx = idx;
            }
        }
    }
    tip_idx
}

/// Outcome of one [`DeterministicRunner::execute_merge`] pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutcome {
    /// PR was merged (or `pr: none` / already merged) and `task_done` succeeded.
    MergedAndDone {
        pr_url: Option<String>,
        pr_head_sha: Option<String>,
        merge_commit: Option<String>,
        /// Non-server devices skipped over SSH during deterministic `--skip-unreachable`
        /// deploy (exit 3), if any.
        skipped_hosts: Vec<String>,
        /// Catch-up command to run once skipped host(s) wake up, if any.
        catch_up_command: Option<String>,
    },
    /// PR was merged (or `pr: none` / already merged), but the standing pass named
    /// `after merge:` acceptance checks; a Trail Rule handoff note was written so an
    /// after-merge review judge runs before finishing the task.
    AwaitingAfterMerge {
        pr_url: Option<String>,
        pr_head_sha: Option<String>,
        merge_commit: Option<String>,
    },
    /// Pass was voided (or already voided) and the task was returned to `open`.
    Reopened { reason: String },
    /// Required human review held past the limit: an `action` ask was created and the task
    /// moved to `blocked`.
    BlockedForReview { ask_id: i64, reason: String },
    /// PR is still waiting (checks pending, checks failed with finding noted, branch just
    /// updated, or worker still running). The run parks in `waiting_external` (releasing
    /// merge/deploy conflict locks immediately) and is re-claimed in place on a future tick
    /// instead of inserting a fresh `runs` row on every poll.
    Deferred {
        reason: String,
        pr_head_sha: Option<String>,
    },
    /// Task is no longer in `review` or no longer has a standing pass.
    Noop { reason: String },
    /// Pass note names an ambiguous or foreign PR URL that cannot be merged automatically.
    Unclear { reason: String },
    /// Standing `review: pass` was stale (for example, on an older head of a shared PR) and
    /// was voided in place (keeping the task in `review`) so `board-server` schedules a fresh
    /// review judge on the current PR head.
    ReReviewRequested { reason: String },
    /// Deterministic `deploy/upgrade.sh` after-merge deploy could not complete; a Trail Rule
    /// `finding` note was written so the server falls back to the LLM `AfterMerge` judge.
    FallbackToAfterMergeJudge { reason: String },
}

/// Reason returned when the task is already merged and handed off to an LLM after-merge
/// review judge (so the merge run itself should complete as `succeeded`, not wait in
/// `waiting_external`).
const WAITING_FOR_AFTER_MERGE_JUDGE_REASON: &str =
    "already merged; waiting for after-merge review judge";

impl MergeOutcome {
    /// Whether this pass deferred waiting on GitHub checks or a running worker.
    pub fn is_deferred(&self) -> bool {
        matches!(self, Self::Deferred { .. })
    }

    /// Whether this deferred pass should park the existing `Merge` run in
    /// `waiting_external` for coalesced in-place re-polling (rather than closing the run
    /// as `succeeded`).
    pub fn should_wait_external(&self) -> bool {
        matches!(
            self,
            Self::Deferred { reason, .. } if reason != WAITING_FOR_AFTER_MERGE_JUDGE_REASON
        )
    }

    /// Reason text when [`Self::Deferred`].
    pub fn deferred_reason(&self) -> Option<&str> {
        match self {
            Self::Deferred { reason, .. } => Some(reason.as_str()),
            _ => None,
        }
    }

    /// Structured JSON outcome recorded on `PATCH /v1/runs/{id}`.
    pub fn to_outcome_json(&self) -> Value {
        match self {
            Self::MergedAndDone {
                pr_url,
                pr_head_sha,
                merge_commit,
                skipped_hosts,
                catch_up_command,
            } => {
                let mut obj = json!({
                    "status": "merged_and_done",
                    "pr_url": pr_url,
                    "merge_commit": merge_commit,
                });
                if let Some(sha) = pr_head_sha {
                    obj["pr_head_sha"] = json!(sha);
                }
                if !skipped_hosts.is_empty() {
                    obj["skipped_hosts"] = json!(skipped_hosts);
                }
                if let Some(cmd) = catch_up_command {
                    obj["catch_up_command"] = json!(cmd);
                }
                obj
            }
            Self::AwaitingAfterMerge {
                pr_url,
                pr_head_sha,
                merge_commit,
            } => {
                let mut obj = json!({
                    "status": "awaiting_after_merge",
                    "pr_url": pr_url,
                    "merge_commit": merge_commit,
                });
                if let Some(sha) = pr_head_sha {
                    obj["pr_head_sha"] = json!(sha);
                }
                obj
            }
            Self::Reopened { reason } => json!({
                "status": "reopened",
                "reason": reason,
            }),
            Self::BlockedForReview { ask_id, reason } => json!({
                "status": "blocked_for_review",
                "ask_id": ask_id,
                "reason": reason,
            }),
            Self::Deferred {
                reason,
                pr_head_sha,
            } => {
                let mut obj = json!({
                    "status": "deferred",
                    "reason": reason,
                });
                if let Some(sha) = pr_head_sha {
                    obj["pr_head_sha"] = json!(sha);
                }
                obj
            }
            Self::Noop { reason } => json!({
                "status": "noop",
                "reason": reason,
            }),
            Self::Unclear { reason } => json!({
                "status": "unclear",
                "reason": reason,
            }),
            Self::ReReviewRequested { reason } => json!({
                "status": "re_review_requested",
                "reason": reason,
            }),
            Self::FallbackToAfterMergeJudge { reason } => json!({
                "status": "fallback_after_merge",
                "reason": reason,
            }),
        }
    }

    /// Structured JSON outcome enriched with coalesced poll metadata (`poll_count`,
    /// `first_deferred_at`, `last_polled_at`, and `prev_pr_head_sha` when a new commit
    /// arrived on the PR) derived from the run's previous outcome JSON.
    ///
    /// When `pr_head_sha` changes compared to the previous deferred poll, `poll_count`
    /// resets to `1` so server-side backoff drops back to the initial fast interval (60s)
    /// for the newly pushed commit.
    pub fn to_outcome_json_with_poll(&self, prev_outcome: Option<&Value>, now: Timestamp) -> Value {
        let mut out = self.to_outcome_json();
        let prev_poll_count = prev_outcome
            .and_then(|v| v.get("poll_count"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let prev_unknown_polls = prev_outcome
            .and_then(|v| v.get("unknown_polls"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let prev_sha = prev_outcome
            .and_then(|v| v.get("pr_head_sha"))
            .and_then(Value::as_str);
        let prev_prev_sha = prev_outcome
            .and_then(|v| v.get("prev_pr_head_sha"))
            .and_then(Value::as_str);
        let prev_reason = prev_outcome
            .and_then(|v| v.get("reason"))
            .and_then(Value::as_str);
        let prev_first = prev_outcome
            .and_then(|v| v.get("first_deferred_at"))
            .and_then(Value::as_str);

        if let Self::Deferred {
            reason,
            pr_head_sha,
        } = self
        {
            let just_updated_branch = reason == "updated PR branch from base; waiting for checks";
            let computing_mergeability = reason == MERGE_REASON_COMPUTING_MERGEABILITY;
            let prev_branch_updated = prev_outcome
                .and_then(|v| v.get("branch_updated"))
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || prev_outcome
                    .and_then(|v| v.get("reason"))
                    .and_then(Value::as_str)
                    == Some("updated PR branch from base; waiting for checks");
            let branch_updated = just_updated_branch
                || (prev_branch_updated
                    && matches!(
                        reason.as_str(),
                        "checks still pending"
                            | "merge submitted; waiting for GitHub to report merged state"
                            | MERGE_REASON_ALREADY_IN_PROGRESS
                            | MERGE_REASON_COMPUTING_MERGEABILITY
                    ));
            let sha_changed = match (prev_sha, pr_head_sha.as_deref()) {
                (Some(old), Some(new)) => old != new,
                _ => false,
            };
            // Reset `poll_count` and `first_deferred_at` when `pr_head_sha` advances OR when
            // `gh pr update-branch` just ran (which returns the pre-update `head_oid` before
            // GitHub's merge commit is read), so the 25m active-head serialization window and
            // fast 60s poll start cleanly from the branch update. Do not escalate `poll_count`
            // on transient GitHub `UNKNOWN` mergeability polls so older PRs do not suffer
            // backoff inversion behind newer siblings.
            let reset_window = sha_changed || just_updated_branch;
            let poll_count = if reset_window {
                1
            } else if computing_mergeability {
                prev_poll_count.max(1)
            } else {
                prev_poll_count.saturating_add(1)
            };
            let now_rfc3339 = now.to_rfc3339();
            let first_deferred_at = if reset_window {
                now_rfc3339.clone()
            } else {
                prev_first
                    .map(str::to_owned)
                    .unwrap_or_else(|| now_rfc3339.clone())
            };
            out["poll_count"] = json!(poll_count);
            out["first_deferred_at"] = json!(first_deferred_at);
            out["last_polled_at"] = json!(now_rfc3339);
            if computing_mergeability {
                let unknown_polls = if reset_window {
                    1
                } else {
                    prev_unknown_polls.saturating_add(1)
                };
                out["unknown_polls"] = json!(unknown_polls);
            }
            if branch_updated {
                out["branch_updated"] = json!(true);
            }
            if sha_changed && let Some(old) = prev_sha {
                out["prev_pr_head_sha"] = json!(old);
            } else if !is_after_merge_deploy_deferred_reason(reason)
                && let Some(old) = prev_prev_sha.filter(|s| Some(*s) != pr_head_sha.as_deref())
            {
                out["prev_pr_head_sha"] = json!(old);
            }
        } else {
            if prev_poll_count > 0 {
                out["poll_count"] = json!(prev_poll_count.saturating_add(1));
                if let Some(first) = prev_first {
                    out["first_deferred_at"] = json!(first);
                }
            }
            if let Self::MergedAndDone {
                pr_url: Some(_),
                pr_head_sha,
                ..
            }
            | Self::AwaitingAfterMerge {
                pr_url: Some(_),
                pr_head_sha,
                ..
            } = self
                && !prev_reason.is_some_and(is_after_merge_deploy_deferred_reason)
                && let Some(old) = prev_sha
                    .filter(|s| Some(*s) != pr_head_sha.as_deref())
                    .or_else(|| prev_prev_sha.filter(|s| Some(*s) != pr_head_sha.as_deref()))
            {
                out["prev_pr_head_sha"] = json!(old);
            }
        }
        out
    }
}

/// Outcome of one [`DeterministicRunner::execute_housekeeping`] pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HousekeepingOutcome {
    /// Posted the Trail Rule note and released `task_id` back to `open`.
    Opened {
        task_id: TaskId,
        action: &'static str,
    },
    /// Posted the Trail Rule note and parked `task_id` as `blocked` (e.g. pending an open ask).
    Blocked {
        task_id: TaskId,
        action: &'static str,
    },
    /// Posted the Trail Rule note and returned `task_id` from `blocked` to `review`.
    ResumedReview {
        task_id: TaskId,
        action: &'static str,
    },
    /// Nothing remained to do (task already moved, ask missing, etc.).
    Noop { reason: String },
}

impl HousekeepingOutcome {
    /// Structured JSON outcome recorded on `PATCH /v1/runs/{id}`.
    pub fn to_outcome_json(&self) -> Value {
        match self {
            Self::Opened { task_id, action } => json!({
                "status": "opened",
                "task_id": task_id,
                "action": action,
            }),
            Self::Blocked { task_id, action } => json!({
                "status": "blocked",
                "task_id": task_id,
                "action": action,
            }),
            Self::ResumedReview { task_id, action } => json!({
                "status": "resumed_review",
                "task_id": task_id,
                "action": action,
            }),
            Self::Noop { reason } => json!({
                "status": "noop",
                "reason": reason,
            }),
        }
    }
}

/// Dispatcher-agnostic standing review evaluation for `DeterministicRunner`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum StandingReview<'a> {
    Passed(&'a Note),
    Withdrawn,
    Waits,
}

/// Evaluates whether `detail` has a standing `review: pass` decision note written after the
/// task's latest move to `review` by either:
/// - a registered managed `review` [`Run`] for this task (on any device), or
/// - a legacy review judge noted by any device's `dispatch:<device>` agent.
///
/// Only a dispatcher (`dispatch:<device>`) may author `review: void`; a `review: void`
/// decision note from any other agent is ignored so it neither withdraws a standing pass
/// nor reopens a task in `review`.
///
/// Mirrors `board-server`'s `ops::runs::standing_review_pass` so cross-device handoffs
/// between worker, reviewer, and merger work seamlessly without trusting unverified notes.
pub(crate) fn standing_review<'a>(
    detail: &'a TaskDetail,
    review_runs: &[Run],
) -> StandingReview<'a> {
    let newest = detail
        .notes
        .iter()
        .rev()
        .find_map(|n| decision_review_verdict(n).map(|verdict| (n, verdict)));
    let Some((note, verdict)) = newest else {
        return StandingReview::Waits;
    };
    let parked_again = detail
        .history
        .iter()
        .any(|e| invalidates_review_pass(e) && e.at > note.at);
    if parked_again {
        return StandingReview::Waits;
    }
    match verdict {
        ReviewVerdict::Void if is_rereview_void_note(note) => return StandingReview::Waits,
        ReviewVerdict::Void => return StandingReview::Withdrawn,
        ReviewVerdict::Fail => return StandingReview::Waits,
        ReviewVerdict::Pass => {}
    }
    if detail.task.owner.as_ref() == Some(&note.agent) {
        return StandingReview::Waits;
    }
    let by_managed_run = review_runs.iter().any(|r| {
        r.origin == RunOrigin::Managed
            && r.kind == RunKind::Review
            && r.task_id.as_ref() == Some(&detail.task.id)
            && r.agent_id.as_ref() == Some(&note.agent)
            && r.state != RunState::Queued
            && (r.state != RunState::Cancelled || r.started_at.is_some())
    });
    let suffix = format!("(agent {})", note.agent);
    let by_legacy_judge = detail.notes.iter().any(|n| {
        n.agent.source() == board_proto::AgentSource::Dispatch
            && n.text.starts_with(JUDGE_NOTE)
            && n.text.ends_with(&suffix)
    });
    if by_managed_run || by_legacy_judge {
        StandingReview::Passed(note)
    } else {
        StandingReview::Waits
    }
}

/// Native Rust executor for zero-LLM `Merge` and `Housekeeping` runs.
#[derive(Debug, Clone, Default)]
pub struct DeterministicRunner;

impl DeterministicRunner {
    pub fn new() -> Self {
        Self
    }

    pub fn kind(&self) -> &'static str {
        DETERMINISTIC_RUNNER_KIND
    }

    /// Executes a claimed `RunKind::Merge` for `task_id` on `board`, reusing the verified
    /// PR check / `gh pr update-branch` / `gh pr merge --match-head-commit` / `task_done`
    /// logic. `client` must carry this device's `dispatch:<device>` agent id (authorized by
    /// the live `Merge` run without requiring a per-board coordinator lease).
    /// `resolve_project` resolves the local git checkout path for the fetched [`Task`]
    /// (honoring `task.repo` on multi-repo boards).
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_merge<F>(
        &self,
        board: &Board,
        task_id: &TaskId,
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        resolve_project: F,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome>
    where
        F: Fn(&Task) -> std::path::PathBuf,
    {
        self.execute_merge_with_deployer(
            board,
            task_id,
            agent,
            client,
            gh,
            &RealUpgradeDeployer,
            resolve_project,
            merges,
            now,
        )
        .await
    }

    /// Executes a claimed `after-merge-deploy` Deploy Train covering one or more merged tasks
    /// on `board`: deploys the newest descendant commit covering the batch ONCE via
    /// `deploy/upgrade.sh --yes <tip_sha>` and closes every covered task with that deploy check.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_deploy_train<F>(
        &self,
        board: &Board,
        task_ids: &[TaskId],
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        resolve_project: F,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome>
    where
        F: Fn(&Task) -> std::path::PathBuf,
    {
        self.execute_deploy_train_with_deployer(
            board,
            task_ids,
            agent,
            client,
            gh,
            &RealUpgradeDeployer,
            resolve_project,
            merges,
            now,
        )
        .await
    }

    /// Like [`Self::execute_deploy_train`], with an injectable [`UpgradeDeployer`] for testing.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_deploy_train_with_deployer<F>(
        &self,
        board: &Board,
        task_ids: &[TaskId],
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        deployer: &dyn UpgradeDeployer,
        resolve_project: F,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome>
    where
        F: Fn(&Task) -> std::path::PathBuf,
    {
        self.execute_deploy_train_with_detail_deployer(
            board,
            task_ids,
            agent,
            client,
            gh,
            deployer,
            |detail| resolve_project(&detail.task),
            merges,
            now,
        )
        .await
    }

    /// Like [`Self::execute_deploy_train_with_deployer`], passing the full [`TaskDetail`]
    /// (including lease history) to `resolve_project`.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_deploy_train_with_detail_deployer<F>(
        &self,
        board: &Board,
        task_ids: &[TaskId],
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        deployer: &dyn UpgradeDeployer,
        resolve_project: F,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome>
    where
        F: Fn(&TaskDetail) -> std::path::PathBuf,
    {
        let Some(first_id) = task_ids.first() else {
            return Ok(MergeOutcome::Noop {
                reason: "empty deploy train".to_owned(),
            });
        };
        if task_ids.len() == 1 {
            return self
                .execute_merge_with_detail_deployer(
                    board,
                    first_id,
                    agent,
                    client,
                    gh,
                    deployer,
                    resolve_project,
                    merges,
                    now,
                )
                .await;
        }
        if board.deploy_mode == board_proto::DeployMode::Manual {
            let mut last_outcome = MergeOutcome::Noop {
                reason: "empty deploy train".to_owned(),
            };
            for tid in task_ids {
                last_outcome = self
                    .execute_merge_with_detail_deployer(
                        board,
                        tid,
                        agent,
                        client,
                        gh,
                        deployer,
                        &resolve_project,
                        merges,
                        now,
                    )
                    .await?;
            }
            return Ok(last_outcome);
        }

        struct TrainMember {
            detail: TaskDetail,
            pass: Note,
            pr_url: Option<String>,
            sha: String,
            pr_view: Option<PullRequest>,
            ready_at: Timestamp,
        }

        let detail_results = join_all(
            task_ids
                .iter()
                .map(|tid| async move { (tid, client.task(tid).await) }),
        )
        .await;
        let mut review_details: Vec<TaskDetail> = Vec::with_capacity(task_ids.len());
        for (tid, res) in detail_results {
            let detail = match res {
                Ok(d) => d,
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => continue,
                Err(err) => return Err(err.context(format!("reading {tid} for deploy train"))),
            };
            if detail.task.status == TaskStatus::Review {
                review_details.push(detail);
            }
        }

        let runs_results = join_all(review_details.iter().map(|detail| async move {
            let filter = RunFilter {
                task: Some(detail.task.id.clone()),
                kind: Some(RunKind::Review),
                origin: Some(RunOrigin::Managed),
                limit: Some(50),
                ..RunFilter::default()
            };
            client.list_runs(&filter).await
        }))
        .await;

        struct EligibleMember {
            detail: TaskDetail,
            pass: Note,
            pr_url: Option<String>,
            merge_commit: Option<String>,
            ready_at: Timestamp,
        }

        let mut eligible: Vec<EligibleMember> = Vec::with_capacity(review_details.len());
        let mut project: Option<std::path::PathBuf> = None;
        for (detail, runs_res) in review_details.into_iter().zip(runs_results) {
            let tid = detail.task.id.clone();
            let review_runs = match runs_res {
                Ok(runs) => runs,
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Vec::new(),
                Err(err) => return Err(err.context(format!("listing review runs for {tid}"))),
            };
            let pass = match standing_review(&detail, &review_runs) {
                StandingReview::Passed(pass) => pass.clone(),
                _ => continue,
            };
            let left_checks = after_merge_checks(&pass.text);
            if left_checks.is_empty()
                || !has_after_merge_ready_note_after(&detail, pass.id)
                || !is_standard_upgrade_deploy_checks(&left_checks)
                || has_det_after_merge_fallback_note_after(&detail, pass.id)
            {
                continue;
            }
            project.get_or_insert_with(|| resolve_project(&detail));
            let info = after_merge_ready_info(&detail, pass.id);
            let pr_url = info.as_ref().and_then(|i| i.pr_url.clone()).or_else(|| {
                match passed_pr(&detail, &pass, &board.repos) {
                    PassedPr::Url(url) => Some(url),
                    _ => None,
                }
            });
            let merge_commit = info.as_ref().and_then(|i| i.merge_commit.clone());
            let ready_at = detail
                .notes
                .iter()
                .rev()
                .find(|n| {
                    n.id > pass.id
                        && n.agent.source() == AgentSource::Dispatch
                        && n.text.starts_with(AFTER_MERGE_READY_NOTE)
                })
                .map(|n| n.at)
                .unwrap_or(pass.at);
            eligible.push(EligibleMember {
                detail,
                pass,
                pr_url,
                merge_commit,
                ready_at,
            });
        }

        let Some(proj) = project else {
            return Ok(MergeOutcome::Noop {
                reason: "no deploy-eligible tasks remained in deploy train".to_owned(),
            });
        };

        let gh_views = join_all(eligible.iter().map(|m| {
            let proj_ref = proj.as_path();
            async move {
                if m.merge_commit
                    .as_deref()
                    .is_none_or(|c| !is_full_hex_sha(c))
                    && let Some(ref url) = m.pr_url
                {
                    gh.view(proj_ref, url).await.ok()
                } else {
                    None
                }
            }
        }))
        .await;

        let mut members: Vec<TrainMember> = Vec::with_capacity(eligible.len());
        let mut missing_sha_ids: Vec<TaskId> = Vec::new();
        for (mut m, pr_view) in eligible.into_iter().zip(gh_views) {
            if let Some(ref pr) = pr_view
                && let Some(ref mc) = pr.merge_commit
                && is_full_hex_sha(mc)
            {
                m.merge_commit = Some(mc.clone());
            }
            let Some(sha) = m.merge_commit.filter(|c| is_full_hex_sha(c)) else {
                missing_sha_ids.push(m.detail.task.id);
                continue;
            };
            members.push(TrainMember {
                detail: m.detail,
                pass: m.pass,
                pr_url: m.pr_url,
                sha,
                pr_view,
                ready_at: m.ready_at,
            });
        }

        if !missing_sha_ids.is_empty() {
            let reason =
                "no full 40-character merge commit SHA available for deploy/upgrade.sh".to_owned();
            let text = clip_note(format!(
                "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
            ));
            try_join_all(
                missing_sha_ids
                    .iter()
                    .map(|tid| add_note(client, tid, agent, NoteKind::Finding, text.clone())),
            )
            .await?;
        }

        if members.is_empty() {
            return Ok(MergeOutcome::Noop {
                reason: "no deploy-eligible tasks remained in deploy train".to_owned(),
            });
        }

        // Best-effort fetch so `git merge-base --is-ancestor` sees newly merged commits.
        let is_git_repo = proj.join(".git").exists();
        if is_git_repo {
            let _ = tokio::process::Command::new("git")
                .args(["fetch", "--quiet", "origin"])
                .current_dir(&proj)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }

        // Choose the newest descendant commit in the train as `tip_sha`.
        members.sort_by(|a, b| {
            a.ready_at
                .cmp(&b.ready_at)
                .then_with(|| a.detail.task.id.cmp(&b.detail.task.id))
        });
        let tip_idx = if is_git_repo && members.len() > 1 {
            let shas: Vec<&str> = members.iter().map(|m| m.sha.as_str()).collect();
            select_deploy_train_tip(&proj, &shas).await
        } else {
            members.len() - 1
        };
        let member_pr_head_sha = |m: &TrainMember| -> Option<String> {
            m.pr_view
                .as_ref()
                .and_then(|pr| non_empty_trimmed(&pr.head_oid))
                .or_else(|| m.pr_url.is_some().then(|| passed_head(&m.pass)).flatten())
        };
        let mut tip_sha = members[tip_idx].sha.clone();
        let mut tip_pr_url = members[tip_idx].pr_url.clone();
        let mut tip_pr_head_sha = member_pr_head_sha(&members[tip_idx]);
        let tip_ready_at = members[tip_idx].ready_at;

        // Keep only tasks whose merge commit is covered by `tip_sha` (or all members when
        // running against a non-git test directory with a fake deployer).
        let mut covered: Vec<TrainMember> = if !is_git_repo {
            members
        } else {
            let proj_ref = proj.as_path();
            let tip_ref = tip_sha.as_str();
            join_all(members.into_iter().map(|m| async move {
                let ok = m.sha == tip_ref || git_is_ancestor(proj_ref, &m.sha, tip_ref).await;
                (ok, m)
            }))
            .await
            .into_iter()
            .filter_map(|(ok, m)| ok.then_some(m))
            .collect()
        };
        let oldest_ready_at = covered.iter().map(|m| m.ready_at).min().unwrap_or(now);

        // Wait for `main` CI `image` job on `tip_sha` (or a newer strict descendant on
        // `origin/main` published by scheduled or manual `main` CI) before deploying.
        // When `.github/workflows/ci.yml` has automatic `main` triggers (`push`/`schedule`),
        // measure `tip_sha`'s pending timeout from `tip_sha`'s own `ready_at` (not
        // `oldest_ready_at`, which would falsely time out a freshly merged tip when an older
        // train member waited past `DEPLOY_IMAGE_WAIT`). If an older train member has waited
        // past `DEPLOY_IMAGE_WAIT` (or immediately when `ci.yml` is manual-only) while `tip_sha`
        // is still pending, deploy the newest earlier commit (or its green descendant on
        // `origin/main`) whose `image` check is already green so older tasks never starve behind
        // continuous merges (`agent-board-904`). When `ci.yml` is manual-only (`workflow_dispatch`
        // without `push`/`schedule`), wait passively with a deduplicated Trail Rule note instead
        // of timing out into a spurious 90m/180m LLM `AfterMerge` fallback (`agent-board-935`).
        let main_ci_mode = detect_main_ci_trigger_mode(&proj, is_git_repo).await;
        let mut image_resolver = DeployImageResolver::new(gh, &proj, is_git_repo);
        match image_resolver
            .resolve(tip_pr_url.as_deref(), &tip_sha)
            .await
        {
            ImageCheckOutcome::Ready(deploy_sha) => {
                if deploy_sha != tip_sha {
                    tracing::info!(
                        "deploy train tip {tip_sha} has no green image yet; deploying green main descendant {deploy_sha} covering {} task(s)",
                        covered.len()
                    );
                    tip_sha = deploy_sha;
                }
            }
            ImageCheckOutcome::Pending => {
                if main_ci_mode == MainCiTriggerMode::Automatic
                    && now - tip_ready_at >= DEPLOY_IMAGE_WAIT
                {
                    let reason = format!(
                        "main CI `image` check on {tip_sha} stayed pending past {}m",
                        DEPLOY_IMAGE_WAIT.num_minutes()
                    );
                    let text = clip_note(format!(
                        "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                    ));
                    try_join_all(covered.iter().map(|m| {
                        add_note(
                            client,
                            &m.detail.task.id,
                            agent,
                            NoteKind::Finding,
                            text.clone(),
                        )
                    }))
                    .await?;
                    return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
                }
                let mut green_candidates: Vec<(String, Option<String>, Option<String>)> =
                    Vec::new();
                if main_ci_mode == MainCiTriggerMode::ManualOnly
                    || now - oldest_ready_at >= DEPLOY_IMAGE_WAIT
                {
                    let mut checked_shas: BTreeSet<String> = BTreeSet::new();
                    checked_shas.insert(tip_sha.clone());
                    for member in covered.iter().rev() {
                        if !checked_shas.insert(member.sha.clone()) {
                            continue;
                        }
                        if let ImageCheckOutcome::Ready(green_sha) = image_resolver
                            .resolve(member.pr_url.as_deref(), &member.sha)
                            .await
                            && !green_candidates.iter().any(|(s, _, _)| s == &green_sha)
                        {
                            green_candidates.push((
                                green_sha,
                                member.pr_url.clone(),
                                member_pr_head_sha(member),
                            ));
                        }
                    }
                }
                let green_fallback = if green_candidates.is_empty() {
                    None
                } else if is_git_repo && green_candidates.len() > 1 {
                    let shas: Vec<&str> = green_candidates
                        .iter()
                        .map(|(s, _, _)| s.as_str())
                        .collect();
                    let best_idx = select_deploy_train_tip(&proj, &shas).await;
                    Some(green_candidates.swap_remove(best_idx))
                } else {
                    Some(green_candidates.remove(0))
                };
                if let Some((green_sha, green_pr_url, green_pr_head_sha)) = green_fallback {
                    let green_idx_cutoff = covered
                        .iter()
                        .rposition(|m| m.sha == green_sha)
                        .unwrap_or(0);
                    let keep: Vec<bool> = if !is_git_repo {
                        (0..covered.len()).map(|i| i <= green_idx_cutoff).collect()
                    } else {
                        let proj_ref = proj.as_path();
                        let green_ref = green_sha.as_str();
                        join_all(covered.iter().map(|m| async move {
                            m.sha == green_ref || git_is_ancestor(proj_ref, &m.sha, green_ref).await
                        }))
                        .await
                    };
                    if keep.iter().any(|&ok| ok) {
                        let narrowed: Vec<TrainMember> = covered
                            .into_iter()
                            .zip(keep)
                            .filter_map(|(m, ok)| ok.then_some(m))
                            .collect();
                        tracing::info!(
                            "deploy train tip {tip_sha} CI still pending; deploying newest green commit {green_sha} covering {} task(s)",
                            narrowed.len()
                        );
                        tip_sha = green_sha;
                        tip_pr_url = green_pr_url;
                        tip_pr_head_sha = green_pr_head_sha;
                        covered = narrowed;
                    } else {
                        if main_ci_mode == MainCiTriggerMode::ManualOnly {
                            try_join_all(
                                covered
                                    .iter()
                                    .filter(|m| {
                                        !has_passive_deploy_wait_note_after(&m.detail, m.pass.id)
                                    })
                                    .map(|m| {
                                        let checks = after_merge_checks(&m.pass.text);
                                        let text = format_passive_deploy_wait_note(
                                            now, agent, &tip_sha, m.ready_at, &checks,
                                        );
                                        add_note(
                                            client,
                                            &m.detail.task.id,
                                            agent,
                                            NoteKind::Note,
                                            text,
                                        )
                                    }),
                            )
                            .await?;
                        }
                        return Ok(MergeOutcome::Deferred {
                            reason: image_wait_deferred_reason(main_ci_mode, &tip_sha, true),
                            pr_head_sha: Some(tip_sha),
                        });
                    }
                } else if main_ci_mode == MainCiTriggerMode::Automatic
                    && now - oldest_ready_at >= DEPLOY_IMAGE_WAIT * 2
                {
                    let reason = format!(
                        "deploy train waited past {}m without any green main CI `image` check (tip {tip_sha} still pending)",
                        (DEPLOY_IMAGE_WAIT * 2).num_minutes()
                    );
                    let text = clip_note(format!(
                        "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                    ));
                    try_join_all(covered.iter().map(|m| {
                        add_note(
                            client,
                            &m.detail.task.id,
                            agent,
                            NoteKind::Finding,
                            text.clone(),
                        )
                    }))
                    .await?;
                    return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
                } else {
                    if main_ci_mode == MainCiTriggerMode::ManualOnly {
                        try_join_all(
                            covered
                                .iter()
                                .filter(|m| {
                                    !has_passive_deploy_wait_note_after(&m.detail, m.pass.id)
                                })
                                .map(|m| {
                                    let checks = after_merge_checks(&m.pass.text);
                                    let text = format_passive_deploy_wait_note(
                                        now, agent, &tip_sha, m.ready_at, &checks,
                                    );
                                    add_note(client, &m.detail.task.id, agent, NoteKind::Note, text)
                                }),
                        )
                        .await?;
                    }
                    return Ok(MergeOutcome::Deferred {
                        reason: image_wait_deferred_reason(main_ci_mode, &tip_sha, true),
                        pr_head_sha: Some(tip_sha),
                    });
                }
            }
            ImageCheckOutcome::Failed(names) => {
                let reason = format!(
                    "main CI `image` check failed on {tip_sha} ({})",
                    names.join(", ")
                );
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                try_join_all(covered.iter().map(|m| {
                    add_note(
                        client,
                        &m.detail.task.id,
                        agent,
                        NoteKind::Finding,
                        text.clone(),
                    )
                }))
                .await?;
                return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
            }
            ImageCheckOutcome::Error(err) => {
                let reason =
                    format!("reading main CI `image` status for {tip_sha} failed: {err:#}");
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                try_join_all(covered.iter().map(|m| {
                    add_note(
                        client,
                        &m.detail.task.id,
                        agent,
                        NoteKind::Finding,
                        text.clone(),
                    )
                }))
                .await?;
                return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
            }
        }

        // Execute `deploy/upgrade.sh --yes --skip-unreachable --no-restart-local <tip_sha>` ONCE
        // for the whole train.
        let train_ids: Vec<String> = covered
            .iter()
            .map(|m| m.detail.task.id.to_string())
            .collect();
        let check_cmd = format!("deploy/upgrade.sh --yes --skip-unreachable {tip_sha}");
        match deployer.run_upgrade(&proj, &tip_sha).await {
            Ok(out) if out.exit_code == 0 || out.exit_code == 3 => {
                let exit_code = out.exit_code;
                let skipped = (exit_code == 3)
                    .then(|| parse_skipped_upgrade_output(&out.output_tail, &tip_sha));
                let covered_len = covered.len();
                let output_tail_ref = out.output_tail.as_str();
                let outcomes = join_all(covered.iter().map(|m| {
                    let tip_sha_ref = tip_sha.as_str();
                    let check_cmd_ref = check_cmd.as_str();
                    let skipped_ref = skipped.as_ref();
                    let train_ids_ref = train_ids.as_slice();
                    async move {
                        let fresh_detail = match client.task(&m.detail.task.id).await {
                            Ok(d) => d,
                            Err(_) => m.detail.clone(),
                        };
                        if fresh_detail.task.status == TaskStatus::Done {
                            return Ok(m.detail.task.id.clone());
                        }
                        if let Some(info) = skipped_ref {
                            let trail_text = format_skipped_deploy_trail_note(
                                now,
                                agent,
                                tip_sha_ref,
                                Some(train_ids_ref),
                                info,
                            );
                            if let Err(err) = add_note(
                                client,
                                &m.detail.task.id,
                                agent,
                                NoteKind::Note,
                                trail_text,
                            )
                            .await
                            {
                                tracing::warn!(
                                    "{}: deploy train {tip_sha_ref} exited 3, but recording Trail Rule skip note failed: {err:#}",
                                    m.detail.task.id
                                );
                                return Err(format!("{}: {err:#}", m.detail.task.id));
                            }
                        }
                        let (mut extra, pass_text) = build_upgrade_success_records(
                            tip_sha_ref,
                            &m.sha,
                            m.pr_url.as_deref(),
                            Some(covered_len),
                            check_cmd_ref,
                            exit_code,
                            skipped_ref,
                            output_tail_ref,
                        );
                        if m.pr_view.is_none() {
                            if let Some(ref url) = m.pr_url {
                                extra.push(NewEvidence {
                                    kind: EvidenceKind::Pr,
                                    value: url.clone(),
                                    exit_code: None,
                                });
                            }
                            extra.push(NewEvidence {
                                kind: EvidenceKind::Commit,
                                value: m.sha.clone(),
                                exit_code: None,
                            });
                        }
                        if let Err(err) = self
                            .finish_task_with_extra(
                                agent,
                                client,
                                &fresh_detail,
                                &m.pass,
                                m.pr_view.as_ref(),
                                extra,
                            )
                            .await
                        {
                            tracing::warn!(
                                "{}: deploy train {tip_sha_ref} succeeded (exit {exit_code}), but closing task failed: {err:#}",
                                m.detail.task.id
                            );
                            return Err(format!("{}: {err:#}", m.detail.task.id));
                        }
                        if let Err(err) = add_note(
                            client,
                            &m.detail.task.id,
                            agent,
                            NoteKind::Decision,
                            pass_text,
                        )
                        .await
                        {
                            tracing::warn!(
                                "{}: deployed in train {tip_sha_ref}, but recording trailing pass note failed: {err:#}",
                                m.detail.task.id
                            );
                        }
                        Ok(m.detail.task.id.clone())
                    }
                }))
                .await;
                let mut closed = 0usize;
                let mut close_errors: Vec<String> = Vec::new();
                for outcome in outcomes {
                    match outcome {
                        Ok(tid) => {
                            closed += 1;
                            merges.remove(&tid);
                        }
                        Err(err) => close_errors.push(err),
                    }
                }
                if closed == 0 && !close_errors.is_empty() {
                    bail!(
                        "deploy train at {tip_sha} succeeded (exit {exit_code}), but closing all covered tasks failed: {}",
                        close_errors.join("; ")
                    );
                }
                if let Some(ref info) = skipped {
                    tracing::info!(
                        "deploy train finished {closed}/{} task(s) [{}] at {tip_sha} (exit 3; skipped unreachable SSH device(s): {})",
                        covered.len(),
                        train_ids.join(", "),
                        format_skipped_hosts(&info.skipped_hosts)
                    );
                } else {
                    tracing::info!(
                        "deploy train finished {closed}/{} task(s) [{}] at {tip_sha}",
                        covered.len(),
                        train_ids.join(", ")
                    );
                }
                Ok(MergeOutcome::MergedAndDone {
                    pr_url: tip_pr_url,
                    pr_head_sha: tip_pr_head_sha,
                    merge_commit: Some(tip_sha),
                    skipped_hosts: skipped
                        .as_ref()
                        .map(|i| i.skipped_hosts.clone())
                        .unwrap_or_default(),
                    catch_up_command: skipped.map(|i| i.catch_up_command),
                })
            }
            Ok(out) => {
                let tail = if out.output_tail.is_empty() {
                    "no output".to_owned()
                } else {
                    out.output_tail
                };
                if is_upgrade_lock_contention(&tail) {
                    let lock_wait_since = covered
                        .iter()
                        .filter_map(|m| first_lock_wait_note_after(&m.detail, m.pass.id))
                        .min();
                    if lock_wait_since.is_none_or(|since| now - since < DEPLOY_LOCK_WAIT) {
                        let note_text =
                            format_lock_wait_note(now, agent, &tip_sha, &check_cmd, &tail);
                        try_join_all(
                            covered
                                .iter()
                                .filter(|m| {
                                    first_lock_wait_note_after(&m.detail, m.pass.id).is_none()
                                })
                                .map(|m| {
                                    add_note(
                                        client,
                                        &m.detail.task.id,
                                        agent,
                                        NoteKind::Note,
                                        note_text.clone(),
                                    )
                                }),
                        )
                        .await?;
                        return Ok(MergeOutcome::Deferred {
                            reason: format!("server upgrade lock is busy; retrying later ({tail})"),
                            pr_head_sha: Some(tip_sha),
                        });
                    }
                }
                let reason = format!(
                    "{check_cmd} (train [{}]) exited {}: {tail}",
                    train_ids.join(", "),
                    out.exit_code
                );
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                try_join_all(covered.iter().map(|m| {
                    add_note(
                        client,
                        &m.detail.task.id,
                        agent,
                        NoteKind::Finding,
                        text.clone(),
                    )
                }))
                .await?;
                Ok(MergeOutcome::FallbackToAfterMergeJudge { reason })
            }
            Err(err) => {
                let reason = format!(
                    "{check_cmd} (train [{}]) error: {err:#}",
                    train_ids.join(", ")
                );
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                try_join_all(covered.iter().map(|m| {
                    add_note(
                        client,
                        &m.detail.task.id,
                        agent,
                        NoteKind::Finding,
                        text.clone(),
                    )
                }))
                .await?;
                Ok(MergeOutcome::FallbackToAfterMergeJudge { reason })
            }
        }
    }

    /// Like [`Self::execute_merge`], with an injectable [`UpgradeDeployer`] for testing
    /// zero-LLM deterministic `deploy/upgrade.sh --yes <sha>` after-merge deployments.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_merge_with_deployer<F>(
        &self,
        board: &Board,
        task_id: &TaskId,
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        deployer: &dyn UpgradeDeployer,
        resolve_project: F,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome>
    where
        F: Fn(&Task) -> std::path::PathBuf,
    {
        self.execute_merge_with_detail_deployer(
            board,
            task_id,
            agent,
            client,
            gh,
            deployer,
            |detail| resolve_project(&detail.task),
            merges,
            now,
        )
        .await
    }

    /// Like [`Self::execute_merge_with_deployer`], passing the full [`TaskDetail`] (including
    /// lease history) to `resolve_project`.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_merge_with_detail_deployer<F>(
        &self,
        board: &Board,
        task_id: &TaskId,
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        deployer: &dyn UpgradeDeployer,
        resolve_project: F,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome>
    where
        F: Fn(&TaskDetail) -> std::path::PathBuf,
    {
        let runs_filter = RunFilter {
            task: Some(task_id.clone()),
            kind: Some(RunKind::Review),
            origin: Some(RunOrigin::Managed),
            limit: Some(50),
            ..RunFilter::default()
        };
        let (detail_res, runs_res) =
            tokio::join!(client.task(task_id), client.list_runs(&runs_filter));
        let detail = match detail_res {
            Ok(detail) => detail,
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                merges.remove(task_id);
                return Ok(MergeOutcome::Noop {
                    reason: format!("{task_id} no longer exists"),
                });
            }
            Err(err) => return Err(err.context(format!("reading {task_id} for merge"))),
        };
        let project = resolve_project(&detail);
        if detail.task.status != TaskStatus::Review {
            merges.remove(task_id);
            return Ok(MergeOutcome::Noop {
                reason: format!("{task_id} is no longer in review"),
            });
        }
        let review_runs = match runs_res {
            Ok(runs) => runs,
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => Vec::new(),
            Err(err) => {
                return Err(err.context(format!("listing review runs for {task_id}")));
            }
        };
        let pass = match standing_review(&detail, &review_runs) {
            StandingReview::Passed(pass) => pass,
            StandingReview::Withdrawn => {
                client
                    .task_action(task_id, "release")
                    .await
                    .with_context(|| format!("setting {task_id} open after review: void"))?;
                merges.remove(task_id);
                return Ok(MergeOutcome::Reopened {
                    reason: "review pass was previously voided".to_owned(),
                });
            }
            StandingReview::Waits => {
                return Ok(MergeOutcome::Noop {
                    reason: format!("{task_id} has no standing review: pass"),
                });
            }
        };

        let manual_deploy = board.deploy_mode == board_proto::DeployMode::Manual;
        let left_checks = after_merge_checks(&pass.text);
        if !manual_deploy
            && !left_checks.is_empty()
            && has_after_merge_ready_note_after(&detail, pass.id)
        {
            if is_standard_upgrade_deploy_checks(&left_checks)
                && !has_det_after_merge_fallback_note_after(&detail, pass.id)
            {
                return self
                    .execute_deterministic_after_merge_deploy(
                        board, &detail, pass, agent, client, gh, deployer, &project, merges, now,
                    )
                    .await;
            }
            return Ok(MergeOutcome::Deferred {
                reason: WAITING_FOR_AFTER_MERGE_JUDGE_REASON.to_owned(),
                pr_head_sha: None,
            });
        }

        let task = &detail.task;
        // Wait while the worker that owns the task is still actively running.
        if let Some(owner) = task.owner.as_ref().filter(|owner| *owner != agent) {
            let running = match client.agent_info(owner).await {
                Ok(info) => info.state == AgentState::Running,
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => false,
                Err(err) => return Err(err.context(format!("reading owner {owner}"))),
            };
            if running {
                return Ok(MergeOutcome::Deferred {
                    reason: format!("task owner {owner} is still running"),
                    pr_head_sha: None,
                });
            }
        }

        let passed = passed_pr(&detail, pass, &board.repos);
        // Reject loop-capped after-merge passes BEFORE calling `advance_pr` so a capped
        // follow-up PR is never merged before being voided and reopened.
        if !manual_deploy && !left_checks.is_empty() {
            let planned_pr = match &passed {
                PassedPr::None => Some(None),
                PassedPr::Url(url) => Some(Some(url.as_str())),
                PassedPr::Unclear(_) => None,
            };
            if let Some(pr_opt) = planned_pr
                && after_merge_loop_detected(&detail, pass.id, pr_opt)
            {
                let text = clip_note(format!(
                    "finding: the after-merge review pass still left post-merge checks unrun (`after merge:` lines remained after the merge): {}",
                    left_checks.join("; ")
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                let why = "its after-merge review pass left post-merge checks unrun";
                reopen_passed_task(agent, client, task, why).await?;
                merges.remove(&task.id);
                return Ok(MergeOutcome::Reopened {
                    reason: why.to_owned(),
                });
            }
        }
        let merged = match passed {
            PassedPr::None => None,
            PassedPr::Unclear(why) => {
                merges.remove(&task.id);
                return match handle_unclear_pr(board, agent, client, &detail, pass, &why).await? {
                    UnclearPrAction::VoidedForReReview => Ok(MergeOutcome::Unclear { reason: why }),
                    UnclearPrAction::BlockedForAsk { ask_id, reason } => {
                        Ok(MergeOutcome::BlockedForReview { ask_id, reason })
                    }
                };
            }
            PassedPr::Url(url) => {
                let parked_at = parked_in_review_at(&detail);
                let mut merge = match merges.get(&task.id) {
                    Some(existing) => {
                        let mut m = existing.clone();
                        m.reset_if_before(parked_at);
                        m
                    }
                    None => Merge::new(now),
                };
                merge.read_at = now;
                merges.insert(task.id.clone(), merge.clone());

                let pr = gh
                    .view(&project, &url)
                    .await
                    .with_context(|| format!("reading {url}"))?;
                if pr.state == PrState::Open {
                    match check_shared_pr_merge_gate(
                        board,
                        agent,
                        client,
                        &detail,
                        pass,
                        &url,
                        &pr,
                        Some(&project),
                        &BTreeSet::new(),
                    )
                    .await?
                    {
                        SharedPrGateOutcome::Clear => {}
                        SharedPrGateOutcome::Held(reason) => {
                            merge.clear_hold();
                            merges.insert(task.id.clone(), merge);
                            return Ok(MergeOutcome::Deferred {
                                reason,
                                pr_head_sha: Some(pr.head_oid),
                            });
                        }
                        SharedPrGateOutcome::SelfReReviewRequested(reason) => {
                            merges.remove(&task.id);
                            return Ok(MergeOutcome::ReReviewRequested { reason });
                        }
                    }
                }
                match advance_pr(
                    agent, client, gh, &project, &detail, &url, pr, merges, &mut merge, now,
                )
                .await?
                {
                    AdvanceOutcome::Merged(pr) => Some(pr),
                    AdvanceOutcome::Reopened(reason) => {
                        return Ok(MergeOutcome::Reopened { reason });
                    }
                    AdvanceOutcome::BlockedForReview { ask_id, reason } => {
                        return Ok(MergeOutcome::BlockedForReview { ask_id, reason });
                    }
                    AdvanceOutcome::Deferred { reason, head_sha } => {
                        return Ok(MergeOutcome::Deferred {
                            reason,
                            pr_head_sha: head_sha,
                        });
                    }
                }
            }
        };

        if !left_checks.is_empty() {
            if manual_deploy {
                let already_noted = detail.notes.iter().any(|n| {
                    n.id > pass.id
                        && n.text
                            .starts_with(crate::daemon::judges::MANUAL_DEPLOY_SKIP_NOTE_PREFIX)
                });
                if !already_noted {
                    let note_text = clip_note(format!(
                        "{} (pass #{}): {}; closing task on merge",
                        crate::daemon::judges::MANUAL_DEPLOY_SKIP_NOTE_PREFIX,
                        pass.id,
                        left_checks.join("; ")
                    ));
                    add_note(client, &task.id, agent, NoteKind::Note, note_text).await?;
                }
                tracing::info!(
                    "{}: board deploy_mode=manual; skipped {} post-merge check(s) and finishing task on merge",
                    task.id,
                    left_checks.len()
                );
            } else {
                let current_pr = merged.as_ref().map(|pr| pr.url.as_str());
                if after_merge_loop_detected(&detail, pass.id, current_pr) {
                    let text = clip_note(format!(
                        "finding: the after-merge review pass still left post-merge checks unrun (`after merge:` lines remained after the merge): {}",
                        left_checks.join("; ")
                    ));
                    add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                    let why = "its after-merge review pass left post-merge checks unrun";
                    reopen_passed_task(agent, client, task, why).await?;
                    merges.remove(&task.id);
                    return Ok(MergeOutcome::Reopened {
                        reason: why.to_owned(),
                    });
                }
                let note_text =
                    format_after_merge_ready_note(pass.id, merged.as_ref(), &left_checks);
                add_note(client, &task.id, agent, NoteKind::Note, note_text).await?;
                merges.remove(&task.id);
                let pr_url = merged.as_ref().map(|pr| pr.url.clone());
                let pr_head_sha = merged
                    .as_ref()
                    .and_then(|pr| non_empty_trimmed(&pr.head_oid));
                let merge_commit = merged.as_ref().and_then(|pr| pr.merge_commit.clone());
                tracing::info!(
                    "{}: merged (or no PR); waiting for after-merge review judge for {} left check(s)",
                    task.id,
                    left_checks.len()
                );
                return Ok(MergeOutcome::AwaitingAfterMerge {
                    pr_url,
                    pr_head_sha,
                    merge_commit,
                });
            }
        }

        self.finish_task(agent, client, &detail, pass, merged.as_ref())
            .await?;
        merges.remove(&task.id);
        match &merged {
            Some(pr) => {
                tracing::info!(
                    "{}: finished after review pass via deterministic runner; {} is merged",
                    task.id,
                    pr.url
                );
                Ok(MergeOutcome::MergedAndDone {
                    pr_url: Some(pr.url.clone()),
                    pr_head_sha: non_empty_trimmed(&pr.head_oid),
                    merge_commit: pr.merge_commit.clone(),
                    skipped_hosts: Vec::new(),
                    catch_up_command: None,
                })
            }
            None => {
                tracing::info!(
                    "{}: finished after review pass via deterministic runner; no pull request",
                    task.id
                );
                Ok(MergeOutcome::MergedAndDone {
                    pr_url: None,
                    pr_head_sha: None,
                    merge_commit: None,
                    skipped_hosts: Vec::new(),
                    catch_up_command: None,
                })
            }
        }
    }

    /// Executes a claimed `RunKind::Housekeeping` action natively in Rust.
    pub async fn execute_housekeeping(
        &self,
        action: &HousekeepingAction,
        agent: &AgentId,
        client: &Client,
        workers: &BTreeMap<TaskId, Worker>,
    ) -> Result<HousekeepingOutcome> {
        match action {
            HousekeepingAction::AnswerGoneAsker {
                ask_id,
                task_id,
                asker,
            } => {
                let found = match client.ask(*ask_id).await {
                    Ok(ask) => ask,
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                        return Ok(HousekeepingOutcome::Noop {
                            reason: format!("ask #{ask_id} no longer exists"),
                        });
                    }
                    Err(err) => return Err(err.context(format!("reading ask #{ask_id}"))),
                };
                let (Some(ask_task), Some(answer)) = (found.task, found.answer) else {
                    return Ok(HousekeepingOutcome::Noop {
                        reason: format!("ask #{ask_id} has no task or answer"),
                    });
                };
                let target_task = ask_task;
                if target_task != *task_id {
                    tracing::debug!(
                        "housekeeping ask #{ask_id} belongs to {target_task} (claimed for {task_id})"
                    );
                }
                let asker_id = asker.clone().unwrap_or(found.agent);
                let detail = match client.task(&target_task).await {
                    Ok(detail) => detail,
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                        return Ok(HousekeepingOutcome::Noop {
                            reason: format!("{target_task} no longer exists"),
                        });
                    }
                    Err(err) => return Err(err.context(format!("reading {target_task}"))),
                };
                let answered_at = found.answered_at.unwrap_or(found.created_at);
                let marker = format!("ask #{ask_id}");
                let mut already_noted = detail.notes.iter().any(|n| {
                    n.kind == NoteKind::Decision && n.at >= answered_at && n.text.contains(&marker)
                });
                if asker_id.source() == AgentSource::Dispatch {
                    return match handle_dispatch_ask_answer(
                        client,
                        agent,
                        &detail.task,
                        *ask_id,
                        &asker_id,
                        &answer,
                        &mut already_noted,
                    )
                    .await?
                    {
                        DispatchAskOutcome::Reopened => Ok(HousekeepingOutcome::Opened {
                            task_id: target_task,
                            action: "answer_dispatch_ask",
                        }),
                        DispatchAskOutcome::ResumedReview => {
                            Ok(HousekeepingOutcome::ResumedReview {
                                task_id: target_task,
                                action: "answer_dispatch_ask",
                            })
                        }
                        DispatchAskOutcome::Noop(reason) => {
                            Ok(HousekeepingOutcome::Noop { reason })
                        }
                    };
                }
                if detail.task.status == TaskStatus::Blocked {
                    if !detail.task.auto && detail.task.owner.is_some() {
                        return Ok(HousekeepingOutcome::Noop {
                            reason: format!(
                                "{target_task} is blocked with auto=false; leaving paused"
                            ),
                        });
                    }
                    if detail.asks.iter().any(|a| a.status == AskStatus::Open) {
                        return Ok(HousekeepingOutcome::Noop {
                            reason: format!("{target_task} still has another open ask"),
                        });
                    }
                    if blocked_from_review(&detail) && detail.task.owner.as_ref() != Some(&asker_id)
                    {
                        return match resume_review_after_gone_judge_ask(
                            client,
                            agent,
                            &detail,
                            *ask_id,
                            &asker_id,
                            &answer,
                            &mut already_noted,
                        )
                        .await?
                        {
                            DispatchAskOutcome::Reopened => Ok(HousekeepingOutcome::Opened {
                                task_id: target_task,
                                action: "answer_gone_review_judge_ask",
                            }),
                            DispatchAskOutcome::ResumedReview => {
                                Ok(HousekeepingOutcome::ResumedReview {
                                    task_id: target_task,
                                    action: "answer_gone_review_judge_ask",
                                })
                            }
                            DispatchAskOutcome::Noop(reason) => {
                                Ok(HousekeepingOutcome::Noop { reason })
                            }
                        };
                    }
                }
                if !already_noted {
                    let text = clip_note(format!(
                        "decision: the user answered ask #{ask_id} from {asker_id}, which cannot be woken: {answer}"
                    ));
                    add_note(client, &target_task, agent, NoteKind::Decision, text).await?;
                }
                let held = matches!(
                    detail.task.status,
                    TaskStatus::Doing | TaskStatus::Blocked | TaskStatus::Review
                ) && detail
                    .task
                    .owner
                    .as_ref()
                    .is_none_or(|owner| owner == &asker_id);
                if !held {
                    return Ok(HousekeepingOutcome::Noop {
                        reason: format!("{target_task} is no longer held by {asker_id}"),
                    });
                }
                reopen_held_task(client, agent, &detail.task)
                    .await
                    .with_context(|| format!("setting {target_task} open after ask #{ask_id}"))?;
                tracing::info!(
                    "{target_task}: ask #{ask_id} answered for gone {asker_id}; set open via deterministic runner"
                );
                Ok(HousekeepingOutcome::Opened {
                    task_id: target_task,
                    action: "answer_gone_asker",
                })
            }
            HousekeepingAction::ReleaseAwayOwner {
                task_id,
                owner,
                away_since,
            } => {
                let (detail_res, info_res) =
                    tokio::join!(client.task(task_id), client.agent_info(owner));
                let detail = match detail_res {
                    Ok(detail) => detail,
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                        return Ok(HousekeepingOutcome::Noop {
                            reason: format!("{task_id} no longer exists"),
                        });
                    }
                    Err(err) => return Err(err.context(format!("reading {task_id}"))),
                };
                if detail.task.status != TaskStatus::Doing
                    || detail.task.owner.as_ref() != Some(owner)
                {
                    return Ok(HousekeepingOutcome::Noop {
                        reason: format!("{task_id} is no longer in doing under {owner}"),
                    });
                }
                let info = match info_res {
                    Ok(info) => Some(info),
                    Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => None,
                    Err(err) => return Err(err.context(format!("reading away owner {owner}"))),
                };
                let thread = info
                    .as_ref()
                    .and_then(|i| i.native_ids.get("t3_link"))
                    .map_or_else(|| owner.to_string(), |link| format!("{owner} ({link})"));
                let branch = workers
                    .get(task_id)
                    .and_then(|w| w.branch.clone())
                    .or_else(|| info.and_then(|i| i.branch))
                    .map_or_else(|| "none recorded".to_owned(), |b| format!("`{b}`"));
                let since_at = away_since.unwrap_or(detail.task.updated_at);
                if let Some(open_ask) = detail.asks.iter().find(|a| a.status == AskStatus::Open) {
                    let text = clip_note(format!(
                        "note: the owner was away or ended since {} while ask #{} remains open, \
                         so the dispatcher parked this task as blocked until the ask is answered. \
                         Old thread: {thread}. Branch: {branch}.",
                        since_at.format("%Y-%m-%d %H:%MZ"),
                        open_ask.id
                    ));
                    add_note(client, task_id, agent, NoteKind::Note, text).await?;
                    // Clear the away owner and release task leases before parking as `blocked`
                    // so `AnswerGoneAsker` can reopen the task regardless of whether the open
                    // ask was filed by `owner`, an earlier agent, or `dispatch:*` (the open ask
                    // prevents any worker from claiming the task during the brief transition).
                    let released = client
                        .task_action(task_id, "release")
                        .await
                        .with_context(|| {
                            format!(
                                "releasing away {owner} on {task_id} before parking blocked on ask #{}",
                                open_ask.id
                            )
                        })?;
                    client
                        .update_task(
                            task_id,
                            &UpdateTask {
                                agent: Some(agent.clone().into()),
                                version: released.version,
                                status: Some(TaskStatus::Blocked),
                                title: None,
                                body: None,
                                acceptance: None,
                                priority: None,
                                blockers: None,
                                blocked_reason: Some(format!(
                                    "waiting on open ask #{}: owner {owner} away/ended",
                                    open_ask.id
                                )),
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
                        .with_context(|| {
                            format!(
                                "parking {task_id} as blocked for away {owner} on open ask #{}",
                                open_ask.id
                            )
                        })?;
                    tracing::info!(
                        "{task_id}: {owner} away since {since_at} with open ask #{}; parked blocked via deterministic runner",
                        open_ask.id
                    );
                    return Ok(HousekeepingOutcome::Blocked {
                        task_id: task_id.clone(),
                        action: "release_away_owner",
                    });
                }
                let text = clip_note(format!(
                    "note: the owner was away from this task since {} and still was after the \
                     server's repeat notice, or its thread is gone, so the dispatcher set it \
                     open for a new worker. Old thread: {thread}. Branch: {branch}.",
                    since_at.format("%Y-%m-%d %H:%MZ")
                ));
                add_note(client, task_id, agent, NoteKind::Note, text).await?;
                client
                    .task_action(task_id, "release")
                    .await
                    .with_context(|| format!("setting {task_id} open from away {owner}"))?;
                tracing::info!(
                    "{task_id}: {owner} away since {since_at}; set open via deterministic runner"
                );
                Ok(HousekeepingOutcome::Opened {
                    task_id: task_id.clone(),
                    action: "release_away_owner",
                })
            }
            HousekeepingAction::Unknown => {
                bail!("unsupported housekeeping action from a newer server; upgrade board")
            }
        }
    }

    /// Executes a standard mechanical `deploy/upgrade.sh --yes <sha>` after-merge check at
    /// 0 LLM tokens:
    /// 1. Resolves the merged commit SHA (from the `AFTER_MERGE_READY_NOTE` or `gh.view`),
    /// 2. Checks that the `main` CI `image` job succeeded for `<sha>` (deferring with server
    ///    backoff while pending),
    /// 3. Runs `deploy/upgrade.sh --yes <sha>` via `deployer`,
    /// 4. On exit 0, posts a `review: pass` decision note and closes the task with evidence;
    ///    on any failure or timeout, posts a Trail Rule fallback `finding` note so the server
    ///    falls back cleanly to the LLM `AfterMerge` review judge.
    #[allow(clippy::too_many_arguments)]
    async fn execute_deterministic_after_merge_deploy(
        &self,
        board: &Board,
        detail: &TaskDetail,
        pass: &Note,
        agent: &AgentId,
        client: &Client,
        gh: &dyn Gh,
        deployer: &dyn UpgradeDeployer,
        project: &Path,
        merges: &mut BTreeMap<TaskId, Merge>,
        now: Timestamp,
    ) -> Result<MergeOutcome> {
        let task = &detail.task;
        let info = after_merge_ready_info(detail, pass.id);
        let pr_url = info.as_ref().and_then(|i| i.pr_url.clone()).or_else(|| {
            match passed_pr(detail, pass, &board.repos) {
                PassedPr::Url(url) => Some(url),
                _ => None,
            }
        });
        let mut merge_commit = info.as_ref().and_then(|i| i.merge_commit.clone());
        let mut pr_view: Option<PullRequest> = None;
        if merge_commit.as_deref().is_none_or(|c| !is_full_hex_sha(c))
            && let Some(ref url) = pr_url
            && let Ok(pr) = gh.view(project, url).await
        {
            if let Some(ref mc) = pr.merge_commit
                && is_full_hex_sha(mc)
            {
                merge_commit = Some(mc.clone());
            }
            pr_view = Some(pr);
        }
        let Some(sha) = merge_commit.filter(|c| is_full_hex_sha(c)) else {
            let reason =
                "no full 40-character merge commit SHA available for deploy/upgrade.sh".to_owned();
            let text = clip_note(format!(
                "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
            ));
            add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
            return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
        };

        // Best-effort fetch so descendant discovery sees newly merged `origin/main` commits.
        let is_git_repo = project.join(".git").exists();
        if is_git_repo {
            let _ = tokio::process::Command::new("git")
                .args(["fetch", "--quiet", "origin"])
                .current_dir(project)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }

        // Wait for `main` CI `image` job on `sha` (or a newer strict descendant on
        // `origin/main` published by scheduled or manual `main` CI) before invoking
        // `deploy/upgrade.sh --yes`. When `ci.yml` has no automatic `main` trigger, wait
        // passively with a deduplicated Trail Rule note instead of falling back after 90m.
        let main_ci_mode = detect_main_ci_trigger_mode(project, is_git_repo).await;
        let mut image_resolver = DeployImageResolver::new(gh, project, is_git_repo);
        let deploy_sha = match image_resolver.resolve(pr_url.as_deref(), &sha).await {
            ImageCheckOutcome::Ready(resolved) => {
                if resolved != sha {
                    tracing::info!(
                        "{}: commit {sha} has no green image yet; deploying green main descendant {resolved}",
                        task.id
                    );
                }
                resolved
            }
            ImageCheckOutcome::Pending => {
                let ready_at = detail
                    .notes
                    .iter()
                    .rev()
                    .find(|n| {
                        n.id > pass.id
                            && n.agent.source() == AgentSource::Dispatch
                            && n.text.starts_with(AFTER_MERGE_READY_NOTE)
                    })
                    .map(|n| n.at)
                    .unwrap_or(pass.at);
                if main_ci_mode == MainCiTriggerMode::Automatic
                    && now - ready_at >= DEPLOY_IMAGE_WAIT
                {
                    let reason = format!(
                        "main CI `image` check on {sha} stayed pending past {}m",
                        DEPLOY_IMAGE_WAIT.num_minutes()
                    );
                    let text = clip_note(format!(
                        "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                    ));
                    add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                    return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
                }
                if main_ci_mode == MainCiTriggerMode::ManualOnly
                    && !has_passive_deploy_wait_note_after(detail, pass.id)
                {
                    let checks = after_merge_checks(&pass.text);
                    let text = format_passive_deploy_wait_note(now, agent, &sha, ready_at, &checks);
                    add_note(client, &task.id, agent, NoteKind::Note, text).await?;
                }
                return Ok(MergeOutcome::Deferred {
                    reason: image_wait_deferred_reason(main_ci_mode, &sha, false),
                    pr_head_sha: Some(sha),
                });
            }
            ImageCheckOutcome::Failed(names) => {
                let reason = format!(
                    "main CI `image` check failed on {sha} ({})",
                    names.join(", ")
                );
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
            }
            ImageCheckOutcome::Error(err) => {
                let reason = format!("reading main CI `image` status for {sha} failed: {err:#}");
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                return Ok(MergeOutcome::FallbackToAfterMergeJudge { reason });
            }
        };

        // Execute `deploy/upgrade.sh --yes --skip-unreachable --no-restart-local --at-least <deploy_sha>`.
        let check_cmd = format!("deploy/upgrade.sh --yes --skip-unreachable {deploy_sha}");
        match deployer.run_upgrade(project, &deploy_sha).await {
            Ok(out) if out.exit_code == 0 || out.exit_code == 3 => {
                let exit_code = out.exit_code;
                let skipped = (exit_code == 3)
                    .then(|| parse_skipped_upgrade_output(&out.output_tail, &deploy_sha));
                if let Some(ref info) = skipped {
                    // Trail Rule: record skipped host(s) and catch-up command BEFORE closing.
                    let trail_text =
                        format_skipped_deploy_trail_note(now, agent, &deploy_sha, None, info);
                    add_note(client, &task.id, agent, NoteKind::Note, trail_text).await?;
                }
                let (mut extra, pass_text) = build_upgrade_success_records(
                    &deploy_sha,
                    &sha,
                    pr_url.as_deref(),
                    None,
                    &check_cmd,
                    exit_code,
                    skipped.as_ref(),
                    &out.output_tail,
                );
                if pr_view.is_none() {
                    if let Some(ref url) = pr_url {
                        extra.push(NewEvidence {
                            kind: EvidenceKind::Pr,
                            value: url.clone(),
                            exit_code: None,
                        });
                    }
                    extra.push(NewEvidence {
                        kind: EvidenceKind::Commit,
                        value: sha.clone(),
                        exit_code: None,
                    });
                }
                // Close the task FIRST so a transient post-restart 502/503 on `task_done`
                // never leaves a `dispatch:*` `review: pass.` decision note that would shadow
                // the original registered reviewer's standing pass.
                self.finish_task_with_extra(agent, client, detail, pass, pr_view.as_ref(), extra)
                    .await?;
                if let Err(err) =
                    add_note(client, &task.id, agent, NoteKind::Decision, pass_text).await
                {
                    tracing::warn!(
                        "{}: deployed and finished, but recording trailing deploy pass note failed: {err:#}",
                        task.id
                    );
                }
                merges.remove(&task.id);
                if let Some(ref info) = skipped {
                    tracing::info!(
                        "{}: deployed {deploy_sha} and finished via deterministic after-merge runner (exit 3; skipped unreachable SSH device(s): {})",
                        task.id,
                        format_skipped_hosts(&info.skipped_hosts)
                    );
                } else {
                    tracing::info!(
                        "{}: deployed {deploy_sha} and finished via deterministic after-merge runner",
                        task.id
                    );
                }
                let pr_head_sha = pr_view
                    .as_ref()
                    .and_then(|pr| non_empty_trimmed(&pr.head_oid))
                    .or_else(|| pr_url.is_some().then(|| passed_head(pass)).flatten());
                Ok(MergeOutcome::MergedAndDone {
                    pr_url,
                    pr_head_sha,
                    merge_commit: Some(deploy_sha),
                    skipped_hosts: skipped
                        .as_ref()
                        .map(|i| i.skipped_hosts.clone())
                        .unwrap_or_default(),
                    catch_up_command: skipped.map(|i| i.catch_up_command),
                })
            }
            Ok(out) => {
                let tail = if out.output_tail.is_empty() {
                    "no output".to_owned()
                } else {
                    out.output_tail
                };
                if is_upgrade_lock_contention(&tail) {
                    let lock_wait_since = first_lock_wait_note_after(detail, pass.id);
                    if lock_wait_since.is_none_or(|since| now - since < DEPLOY_LOCK_WAIT) {
                        if lock_wait_since.is_none() {
                            let note_text =
                                format_lock_wait_note(now, agent, &deploy_sha, &check_cmd, &tail);
                            add_note(client, &task.id, agent, NoteKind::Note, note_text).await?;
                        }
                        return Ok(MergeOutcome::Deferred {
                            reason: format!("server upgrade lock is busy; retrying later ({tail})"),
                            pr_head_sha: Some(deploy_sha),
                        });
                    }
                }
                let reason = format!("{check_cmd} exited {}: {tail}", out.exit_code);
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                Ok(MergeOutcome::FallbackToAfterMergeJudge { reason })
            }
            Err(err) => {
                let reason = format!("{check_cmd} error: {err:#}");
                let text = clip_note(format!(
                    "{DET_AFTER_MERGE_FALLBACK_PREFIX} ({reason}). Falling back to LLM after-merge review judge."
                ));
                add_note(client, &task.id, agent, NoteKind::Finding, text).await?;
                Ok(MergeOutcome::FallbackToAfterMergeJudge { reason })
            }
        }
    }

    async fn finish_task(
        &self,
        agent: &AgentId,
        client: &Client,
        detail: &TaskDetail,
        pass: &Note,
        merged: Option<&PullRequest>,
    ) -> Result<()> {
        self.finish_task_with_extra(agent, client, detail, pass, merged, Vec::new())
            .await
    }

    async fn finish_task_with_extra(
        &self,
        agent: &AgentId,
        client: &Client,
        detail: &TaskDetail,
        pass: &Note,
        merged: Option<&PullRequest>,
        extra_evidence: Vec<NewEvidence>,
    ) -> Result<()> {
        let task = &detail.task;
        let mut evidence = Vec::new();
        if let Some(pr) = merged {
            evidence.push(NewEvidence {
                kind: EvidenceKind::Pr,
                value: pr.url.clone(),
                exit_code: None,
            });
            if let Some(commit) = &pr.merge_commit {
                evidence.push(NewEvidence {
                    kind: EvidenceKind::Commit,
                    value: commit.clone(),
                    exit_code: None,
                });
            }
        }
        evidence.extend(collect_pass_checks(detail, pass));
        for item in extra_evidence {
            if !evidence.iter().any(|e| {
                e.kind == item.kind && e.value == item.value && e.exit_code == item.exit_code
            }) {
                evidence.push(item);
            }
        }
        if evidence.is_empty() {
            evidence.push(NewEvidence {
                kind: EvidenceKind::Artifact,
                value: format!("the review pass in note #{} of {}", pass.id, task.id),
                exit_code: None,
            });
        }
        let mut version = task.version;
        if task.owner.as_ref() != Some(agent) {
            let handed = client
                .update_task(
                    &task.id,
                    &UpdateTask {
                        agent: Some(agent.clone().into()),
                        version,
                        status: None,
                        title: None,
                        body: None,
                        acceptance: None,
                        priority: None,
                        blockers: None,
                        blocked_reason: None,
                        auto: None,
                        not_before: None,
                        rank: None,
                        owner: Some(agent.clone()),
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
                .with_context(|| format!("handing {} to the deterministic runner", task.id))?;
            version = handed.version;
        }
        client
            .done(
                &task.id,
                &DoneTask {
                    agent: agent.clone(),
                    version,
                    evidence,
                    summary: Some(passed_summary(&pass.text)),
                    take: false,
                },
            )
            .await
            .with_context(|| format!("finishing {}", task.id))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(id: i64, agent: &str, kind: NoteKind, text: &str, at: &str) -> Note {
        Note {
            id,
            task: "factory-7".parse().unwrap(),
            agent: agent.parse().unwrap(),
            kind,
            text: text.to_owned(),
            at: at.parse().unwrap(),
        }
    }

    fn detail(notes: Vec<Note>, history: Value) -> TaskDetail {
        serde_json::from_value(json!({
            "task": {
                "id": "factory-7", "board": "factory", "title": "Fix it", "body": "",
                "acceptance": "", "status": "review", "priority": "p2",
                "owner": "t3:worker", "owner_stale": false, "blockers": [], "ready": false,
                "auto": true, "parent": null, "blocked_reason": null,
                "created_by": "t3:user", "version": 4,
                "created_at": "2026-11-08T10:00:00Z", "updated_at": "2026-11-08T11:00:00Z",
            },
            "notes": notes, "evidence": [], "blocks": [], "children": [],
            "history": history,
        }))
        .unwrap()
    }

    fn review_run(agent: &str, state: RunState) -> Run {
        let ts: Timestamp = "2026-11-08T11:30:00Z".parse().unwrap();
        Run {
            id: "run-rev-1".parse().unwrap(),
            task_id: Some("factory-7".parse().unwrap()),
            board: Some("factory".parse().unwrap()),
            kind: RunKind::Review,
            origin: RunOrigin::Managed,
            device: "mac-pro".parse().unwrap(),
            runner: "acp".to_owned(),
            agent_id: Some(agent.parse().unwrap()),
            state,
            lease_expires_at: None,
            worktree_branch: None,
            cwd: None,
            title: None,
            attach_hint: None,
            cost_units: 2,
            policy_version: None,
            outcome: None,
            reason: None,
            transcript_uri: None,
            transcript_sha256: None,
            conflict_locks: Vec::new(),
            created_at: ts,
            started_at: Some(ts),
            ended_at: Some(ts),
            updated_at: ts,
        }
    }

    #[test]
    fn standing_review_accepts_cross_device_managed_review_run_and_rejects_unverified_notes() {
        let pass = note(
            2,
            "antigravity:rev-1",
            NoteKind::Decision,
            "review: pass. Clean diff.\npr: none",
            "2026-11-08T12:00:00Z",
        );
        let parked_before = json!([{
            "seq": 9, "at": "2026-11-08T11:00:00Z", "board": "factory", "actor": "t3:worker",
            "type": "task_updated", "task": "factory-7",
            "payload": {"from": "doing", "to": "review"},
        }]);
        let d = detail(vec![pass.clone()], parked_before.clone());

        // Without a registered review run or legacy dispatch note, pass is rejected.
        assert_eq!(standing_review(&d, &[]), StandingReview::Waits);

        // With a managed review Run from another device (mac-pro), pass stands.
        let run = review_run("antigravity:rev-1", RunState::Succeeded);
        assert!(matches!(
            standing_review(&d, std::slice::from_ref(&run)),
            StandingReview::Passed(n) if n.id == 2
        ));

        // A queued run never authorizes a pass.
        let queued = review_run("antigravity:rev-1", RunState::Queued);
        assert_eq!(standing_review(&d, &[queued]), StandingReview::Waits);

        // A legacy dispatch:* note from another device also authorizes the pass.
        let legacy_start = note(
            1,
            "dispatch:mac-other",
            NoteKind::Note,
            &format!("{JUDGE_NOTE} thread j (agent antigravity:rev-1)"),
            "2026-11-08T11:30:00Z",
        );
        let d_legacy = detail(vec![legacy_start, pass.clone()], parked_before);
        assert!(matches!(
            standing_review(&d_legacy, &[]),
            StandingReview::Passed(n) if n.id == 2
        ));

        // Task owner cannot self-pass even if a run listed them.
        let self_pass = note(
            3,
            "t3:worker",
            NoteKind::Decision,
            "review: pass",
            "2026-11-08T12:00:00Z",
        );
        let self_run = review_run("t3:worker", RunState::Succeeded);
        let d_self = detail(vec![self_pass], json!([]));
        assert_eq!(standing_review(&d_self, &[self_run]), StandingReview::Waits);

        // A later review: void marks it Withdrawn.
        let void = note(
            4,
            "dispatch:mac-air",
            NoteKind::Decision,
            "review: void. Conflict.",
            "2026-11-08T12:30:00Z",
        );
        let d_void = detail(vec![pass, void], json!([]));
        assert_eq!(standing_review(&d_void, &[run]), StandingReview::Withdrawn);
    }

    #[test]
    fn standard_upgrade_deploy_check_matcher_distinguishes_mechanical_from_custom_checks() {
        assert!(is_standard_upgrade_deploy_checks(&[
            "deploy/upgrade.sh --yes".to_owned()
        ]));
        assert!(is_standard_upgrade_deploy_checks(&[
            "run `deploy/upgrade.sh --yes` on main".to_owned()
        ]));
        assert!(!is_standard_upgrade_deploy_checks(&[]));
        assert!(!is_standard_upgrade_deploy_checks(&[
            "deploy/upgrade.sh --yes && curl -sf https://board.example.test/healthz".to_owned()
        ]));
        assert!(!is_standard_upgrade_deploy_checks(&[
            "deploy/upgrade.sh --yes and verify Telegram alerts work".to_owned()
        ]));
        assert!(!is_standard_upgrade_deploy_checks(&[
            "deploy/upgrade.sh --yes --dry-run".to_owned()
        ]));
        assert!(!is_standard_upgrade_deploy_checks(&[
            "deploy/upgrade.sh --yes".to_owned(),
            "inspect /fleet UI screenshot".to_owned()
        ]));
        assert!(!is_standard_upgrade_deploy_checks(&[
            "cargo test --workspace".to_owned()
        ]));
    }

    #[tokio::test]
    async fn deterministic_after_merge_deploy_waits_for_image_deploys_and_falls_back_on_error() {
        use std::sync::{Arc, Mutex};

        use board_proto::{
            AddNote, AgentRole, CreateBoard, CreateRun, CreateTask, DeviceName, Priority,
            RegisterAgent, Runtime, UpdateRun,
        };
        use board_server::{AppState, Db, ManualClock, ServerConfig};

        struct FakeGh {
            image_check: Mutex<Checks>,
        }

        impl Gh for FakeGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                url: &'a str,
            ) -> BoxFuture<'a, Result<PullRequest>> {
                let url = url.to_owned();
                Box::pin(async move {
                    Ok(PullRequest {
                        url,
                        state: crate::gh::PrState::Merged,
                        draft: false,
                        base_ref: "main".to_owned(),
                        head_ref: "feat/deploy-test".to_owned(),
                        head_oid: "1111111111111111111111111111111111111111".to_owned(),
                        cross_repository: false,
                        merge_commit: Some("abcdef0123456789abcdef0123456789abcdef01".to_owned()),
                        merge_state: crate::gh::MergeState::Clean,
                        draft_mergeable: false,
                        review_decision: crate::gh::ReviewDecision::Approved,
                        checks: Checks::Passed,
                        passed_checks: vec!["rust".to_owned()],
                        billing_refused_checks: Vec::new(),
                    })
                })
            }

            fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
                Box::pin(async { Ok(crate::gh::Updated::Done) })
            }

            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
                Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
            }

            fn commit_check_status<'a>(
                &'a self,
                _project: &'a Path,
                _pr_url: Option<&'a str>,
                _sha: &'a str,
                _check_name: &'a str,
            ) -> BoxFuture<'a, Result<Checks>> {
                let state = self.image_check.lock().unwrap().clone();
                Box::pin(async move { Ok(state) })
            }
        }

        struct FakeDeployer {
            result: Mutex<UpgradeRunOutput>,
            calls: Mutex<Vec<String>>,
        }

        impl UpgradeDeployer for FakeDeployer {
            fn run_upgrade<'a>(
                &'a self,
                _project: &'a Path,
                sha: &'a str,
            ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
                self.calls.lock().unwrap().push(sha.to_owned());
                let out = self.result.lock().unwrap().clone();
                Box::pin(async move { Ok(out) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-11-25T12:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock.clone());
        let dev: DeviceName = "mac-air".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base_url = format!("http://{addr}");
        let client_as =
            |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
        let worker_id: AgentId = "t3:worker-1".parse().unwrap();
        let review_id: AgentId = "antigravity:rev-1".parse().unwrap();
        let dispatch_id: AgentId = "dispatch:mac-air".parse().unwrap();
        let client = client_as(Some(dispatch_id.clone()));
        let worker_client = client_as(Some(worker_id.clone()));
        let review_client = client_as(Some(review_id.clone()));
        for (c, id, role) in [
            (&worker_client, &worker_id, AgentRole::Worker),
            (&review_client, &review_id, AgentRole::Worker),
            (&client, &dispatch_id, AgentRole::Coordinator),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some("github.com/o/r".into()),
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = client
            .create_board(&CreateBoard {
                slug: "factory".parse().unwrap(),
                title: "Factory".into(),
                goal: "Ship".into(),
                autopilot: true,
                temporary: false,
                repos: vec!["github.com/o/r".into()],
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();

        let sha = "abcdef0123456789abcdef0123456789abcdef01";
        let setup_task = |title: &str| {
            let client = client.clone();
            let worker_client = worker_client.clone();
            let review_client = review_client.clone();
            let worker_id = worker_id.clone();
            let review_id = review_id.clone();
            let dispatch_id = dispatch_id.clone();
            let dev = dev.clone();
            let title = title.to_owned();
            async move {
                let created = worker_client
                    .create_task(&CreateTask {
                        board: "factory".parse().unwrap(),
                        title,
                        body: "Ship change".into(),
                        acceptance: "deploy/upgrade.sh --yes".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: worker_id.clone(),
                        repo: Some("github.com/o/r".into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                let _ = worker_client
                    .update_task(
                        &created.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: created.version,
                            status: Some(TaskStatus::Review),
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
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
                    .unwrap();
                // Register a completed review run so standing_review verifies the pass note.
                let rev_run = client
                    .create_run(&CreateRun {
                        task_id: Some(created.id.clone()),
                        board: Some("factory".parse().unwrap()),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(review_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(300),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: Some("review".into()),
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: vec![],
                    })
                    .await
                    .unwrap();
                let pass_note = review_client
                    .add_note(
                        &created.id,
                        &AddNote {
                            agent: review_id.clone(),
                            kind: NoteKind::Decision,
                            text: "review: pass. Clean diff.\npr: https://github.com/o/r/pull/42\nafter merge: deploy/upgrade.sh --yes".into(),
                        },
                    )
                    .await
                    .unwrap();
                let _ = client
                    .update_run(
                        &rev_run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            outcome: Some(Some(json!({"status": "review_pass"}))),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                let ready_text = format!(
                    "{AFTER_MERGE_READY_NOTE} review pass #{}. pr: https://github.com/o/r/pull/42; merge_commit: {sha}.\n\
                     after merge: deploy/upgrade.sh --yes",
                    pass_note.id
                );
                let _ = client
                    .add_note(
                        &created.id,
                        &AddNote {
                            agent: dispatch_id.clone(),
                            kind: NoteKind::Note,
                            text: ready_text,
                        },
                    )
                    .await
                    .unwrap();
                created.id
            }
        };

        let runner = DeterministicRunner::new();
        let mut merges = BTreeMap::new();
        let project_for = |_: &Task| dir.path().to_path_buf();

        // Scenario A: `main` CI `image` check is Pending -> Deferred (deployer not invoked).
        let task_a = setup_task("Deploy happy path").await;
        let gh_pending = FakeGh {
            image_check: Mutex::new(Checks::Pending),
        };
        let dep_ok = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 0,
                output_tail: "upgraded ok".into(),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_pending = runner
            .execute_merge_with_deployer(
                &board,
                &task_a,
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_ok,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_pending, MergeOutcome::Deferred { ref reason, .. } if reason.contains("image")),
            "expected Deferred while image check is pending, got {out_pending:?}"
        );
        assert!(dep_ok.calls.lock().unwrap().is_empty());

        // Scenario B: `main` CI `image` check Passed + exit 0 -> review: pass + task Done!
        *gh_pending.image_check.lock().unwrap() = Checks::Passed;
        let out_done = runner
            .execute_merge_with_deployer(
                &board,
                &task_a,
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_ok,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_done, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == sha),
            "expected MergedAndDone, got {out_done:?}"
        );
        assert_eq!(dep_ok.calls.lock().unwrap().as_slice(), &[sha.to_owned()]);
        let detail_a = client.task(&task_a).await.unwrap();
        assert_eq!(detail_a.task.status, TaskStatus::Done);
        assert!(
            detail_a
                .notes
                .iter()
                .any(|n| n.kind == NoteKind::Decision && n.text.starts_with("review: pass.")),
            "expected review: pass decision note: {:?}",
            detail_a.notes
        );
        assert!(
            detail_a.evidence.iter().any(|e| {
                e.kind == EvidenceKind::Check
                    && e.value == format!("deploy/upgrade.sh --yes --skip-unreachable {sha}")
                    && e.exit_code == Some(0)
            }),
            "expected deploy/upgrade.sh check evidence: {:?}",
            detail_a.evidence
        );

        // Scenario C: `deploy/upgrade.sh` exits non-zero -> Trail Rule fallback finding note -> FallbackToAfterMergeJudge!
        let task_c = setup_task("Deploy failure fallback").await;
        let dep_fail = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 1,
                output_tail: "ssh connection refused".into(),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_fail = runner
            .execute_merge_with_deployer(
                &board,
                &task_c,
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_fail,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_fail, MergeOutcome::FallbackToAfterMergeJudge { ref reason } if reason.contains("exited 1")),
            "expected FallbackToAfterMergeJudge on exit 1, got {out_fail:?}"
        );
        let detail_c = client.task(&task_c).await.unwrap();
        assert_eq!(detail_c.task.status, TaskStatus::Review);
        assert!(
            detail_c.notes.iter().any(|n| {
                n.kind == NoteKind::Finding
                    && n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX)
                    && n.text.contains("ssh connection refused")
            }),
            "expected Trail Rule fallback finding note: {:?}",
            detail_c.notes
        );

        // Scenario D: Deploy Train batches multiple merged tasks into ONE `deploy/upgrade.sh --yes <tip>`
        // invocation and closes EVERY covered task with that single deploy check evidence!
        let train_t1 = setup_task("Deploy train member 1").await;
        let train_t2 = setup_task("Deploy train member 2").await;
        let dep_train = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 0,
                output_tail: "upgrade: train ok".into(),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_train = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[train_t1.clone(), train_t2.clone()],
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_train,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_train, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == sha),
            "expected MergedAndDone for deploy train, got {out_train:?}"
        );
        assert_eq!(
            dep_train.calls.lock().unwrap().len(),
            1,
            "deploy train must invoke upgrade.sh exactly ONCE for both tasks"
        );
        for tid in [&train_t1, &train_t2] {
            let d = client.task(tid).await.unwrap();
            assert_eq!(d.task.status, TaskStatus::Done, "{tid} must be done");
            assert!(
                d.evidence.iter().any(|e| {
                    e.kind == EvidenceKind::Check
                        && e.value == format!("deploy/upgrade.sh --yes --skip-unreachable {sha}")
                        && e.exit_code == Some(0)
                }),
                "{tid} must carry shared deploy train check evidence: {:?}",
                d.evidence
            );
        }

        // Scenario E: Single-task exit 3 (non-server SSH device unreachable) -> upgrades
        // reachable hosts, records Trail Rule skip note BEFORE closing, posts `review: pass`
        // naming skipped host(s) and catch-up command, and closes task with exit 3 check.
        let task_e = setup_task("Deploy with sleeping device").await;
        let catch_up_e =
            format!("/repo/deploy/upgrade.sh --config /etc/agent-board/upgrade.conf --yes {sha}");
        let dep_skip = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 3,
                output_tail: format!(
                    "done: the server runs abcdef012345; device revisions:\n\
                       local: abcdef012345 (was 111111111111)\n\
                       laptop-sleep: left out (ssh could not connect)\n\
                     left out because ssh could not connect: laptop-sleep. Once they answer, run: {catch_up_e}"
                ),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_skip = runner
            .execute_merge_with_deployer(
                &board,
                &task_e,
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_skip,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert_eq!(
            out_skip,
            MergeOutcome::MergedAndDone {
                pr_url: Some("https://github.com/o/r/pull/42".to_owned()),
                pr_head_sha: Some("1111111111111111111111111111111111111111".to_owned()),
                merge_commit: Some(sha.to_owned()),
                skipped_hosts: vec!["laptop-sleep".to_owned()],
                catch_up_command: Some(catch_up_e.clone()),
            }
        );
        let out_skip_json = out_skip.to_outcome_json();
        assert_eq!(
            out_skip_json["pr_head_sha"],
            json!("1111111111111111111111111111111111111111")
        );
        assert_eq!(out_skip_json["skipped_hosts"], json!(["laptop-sleep"]));
        assert_eq!(out_skip_json["catch_up_command"], json!(catch_up_e));
        let detail_e = client.task(&task_e).await.unwrap();
        assert_eq!(detail_e.task.status, TaskStatus::Done);
        let trail_note_e = detail_e
            .notes
            .iter()
            .find(|n| {
                n.kind == NoteKind::Note && n.text.starts_with(DET_AFTER_MERGE_SKIPPED_PREFIX)
            })
            .expect("expected Trail Rule skipped-device note on task_e");
        assert!(
            trail_note_e.text.contains("laptop-sleep")
                && trail_note_e.text.contains(&catch_up_e)
                && trail_note_e.text.contains(&now.to_rfc3339())
                && trail_note_e.text.contains(dispatch_id.as_str()),
            "Trail Rule note must name skipped host, catch-up cmd, timestamp, and actor: {}",
            trail_note_e.text
        );
        let pass_note_e = detail_e
            .notes
            .iter()
            .rev()
            .find(|n| {
                n.kind == NoteKind::Decision
                    && n.agent == dispatch_id
                    && n.text.starts_with("review: pass.")
            })
            .expect("expected dispatcher review: pass note on task_e");
        assert!(
            pass_note_e.text.contains("laptop-sleep")
                && pass_note_e.text.contains(&catch_up_e)
                && pass_note_e.text.contains(&format!(
                    "check: deploy/upgrade.sh --yes --skip-unreachable {sha} => 3"
                )),
            "review: pass note must record skipped host, catch-up cmd, and exit 3 check: {}",
            pass_note_e.text
        );
        assert!(
            trail_note_e.id < pass_note_e.id,
            "Trail Rule note must be written before closing/review: pass"
        );
        assert!(
            !detail_e
                .notes
                .iter()
                .any(|n| n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX)),
            "exit 3 must not post fallback finding note"
        );
        assert!(
            detail_e.evidence.iter().any(|e| {
                e.kind == EvidenceKind::Check
                    && e.value == format!("deploy/upgrade.sh --yes --skip-unreachable {sha}")
                    && e.exit_code == Some(3)
            }),
            "expected exit 3 check evidence on task_e: {:?}",
            detail_e.evidence
        );

        // Scenario F: Deploy train exit 3 with multiple sleeping hosts upgrades reachable hosts
        // once and records Trail Rule skip note + review: pass + exit 3 check on EVERY member.
        let train_skip_1 = setup_task("Deploy train skip 1").await;
        let train_skip_2 = setup_task("Deploy train skip 2").await;
        let dep_train_skip = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 3,
                output_tail: format!(
                    "left out because ssh could not connect: laptop-a laptop-b.ts.net. \
                     Once they answer, run: {catch_up_e}"
                ),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_train_skip = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[train_skip_1.clone(), train_skip_2.clone()],
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_train_skip,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert_eq!(dep_train_skip.calls.lock().unwrap().len(), 1);
        assert!(matches!(
            out_train_skip,
            MergeOutcome::MergedAndDone {
                ref skipped_hosts,
                catch_up_command: Some(ref cmd),
                ..
            } if skipped_hosts == &["laptop-a", "laptop-b.ts.net"] && cmd == &catch_up_e
        ));
        for tid in [&train_skip_1, &train_skip_2] {
            let d = client.task(tid).await.unwrap();
            assert_eq!(d.task.status, TaskStatus::Done, "{tid} must be done");
            assert!(
                d.notes.iter().any(|n| {
                    n.kind == NoteKind::Note
                        && n.text.starts_with(DET_AFTER_MERGE_SKIPPED_PREFIX)
                        && n.text.contains("laptop-a, laptop-b.ts.net")
                        && n.text.contains(&catch_up_e)
                }),
                "{tid} must carry Trail Rule skip note: {:?}",
                d.notes
            );
            assert!(
                d.notes.iter().any(|n| {
                    n.kind == NoteKind::Decision
                        && n.agent == dispatch_id
                        && n.text.starts_with("review: pass.")
                        && n.text.contains("laptop-a, laptop-b.ts.net")
                        && n.text.contains("=> 3")
                }),
                "{tid} must carry review: pass note naming skipped hosts: {:?}",
                d.notes
            );
            assert!(
                d.evidence.iter().any(|e| {
                    e.kind == EvidenceKind::Check
                        && e.value == format!("deploy/upgrade.sh --yes --skip-unreachable {sha}")
                        && e.exit_code == Some(3)
                }),
                "{tid} must carry exit 3 check evidence: {:?}",
                d.evidence
            );
        }

        // Scenario G: Deploy train exit 1 (server or non-SSH device failure) still fails
        // deterministic deploy and falls back to LLM judge on every covered task.
        let train_fail_1 = setup_task("Deploy train fail 1").await;
        let train_fail_2 = setup_task("Deploy train fail 2").await;
        let dep_train_fail = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 1,
                output_tail: "upgrade: the server upgrade stopped (see above)".into(),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_train_fail = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[train_fail_1.clone(), train_fail_2.clone()],
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_train_fail,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                out_train_fail,
                MergeOutcome::FallbackToAfterMergeJudge { ref reason }
                    if reason.contains("exited 1")
            ),
            "expected FallbackToAfterMergeJudge on train exit 1, got {out_train_fail:?}"
        );
        for tid in [&train_fail_1, &train_fail_2] {
            let d = client.task(tid).await.unwrap();
            assert_eq!(
                d.task.status,
                TaskStatus::Review,
                "{tid} must remain in review"
            );
            assert!(
                d.notes.iter().any(|n| {
                    n.kind == NoteKind::Finding
                        && n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX)
                }),
                "{tid} must carry fallback finding note: {:?}",
                d.notes
            );
        }

        // Scenario H: Hosts already run a newer `main` descendant commit (`--at-least`) ->
        // succeeds without downgrading or falling back to LLM, recording deployed SHA + ancestry
        // check in evidence.
        let newer_sha = "22562017fd247b52f65709a6bc817f85578eea9f";
        let task_h = setup_task("Already newer descendant single").await;
        let dep_newer = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 0,
                output_tail: format!(
                    "upgrade to {} ({sha})\n\
                     already satisfied (--at-least): every host runs {newer_sha} on main (descendant of {} via git merge-base --is-ancestor)",
                    &sha[..12],
                    &sha[..12]
                ),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_newer = runner
            .execute_merge_with_deployer(
                &board,
                &task_h,
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_newer,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_newer, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == sha),
            "expected MergedAndDone when hosts already run newer main descendant, got {out_newer:?}"
        );
        let detail_h = client.task(&task_h).await.unwrap();
        assert_eq!(detail_h.task.status, TaskStatus::Done);
        assert!(
            detail_h.evidence.iter().any(|e| {
                e.kind == EvidenceKind::Check
                    && e.value == format!("deploy/upgrade.sh --yes --at-least {sha}")
                    && e.exit_code == Some(0)
            }),
            "expected --at-least upgrade check evidence: {:?}",
            detail_h.evidence
        );
        assert!(
            detail_h.evidence.iter().any(|e| {
                e.kind == EvidenceKind::Check
                    && e.value == format!("git merge-base --is-ancestor {sha} {newer_sha}")
                    && e.exit_code == Some(0)
            }),
            "expected ancestry check evidence naming deployed SHA: {:?}",
            detail_h.evidence
        );
        assert!(
            detail_h.notes.iter().any(|n| {
                n.kind == NoteKind::Decision
                    && n.text.starts_with("review: pass.")
                    && n.text.contains(newer_sha)
                    && n.text.contains("git merge-base --is-ancestor")
            }),
            "expected review: pass note naming newer deployed SHA and ancestry check: {:?}",
            detail_h.notes
        );

        // Scenario I: Deploy train where hosts run mixed `main` commits at or ahead of `sha`
        // closes every covered task with `--at-least` and host-summary ancestry evidence.
        let train_newer_1 = setup_task("Already newer train member 1").await;
        let train_newer_2 = setup_task("Already newer train member 2").await;
        let dep_train_newer = FakeDeployer {
            result: Mutex::new(UpgradeRunOutput {
                exit_code: 0,
                output_tail: format!(
                    "already satisfied (--at-least): every host runs a main commit at or ahead of {} (git merge-base --is-ancestor; server={} local={} laptop={})",
                    &sha[..12],
                    &newer_sha[..12],
                    &newer_sha[..12],
                    &sha[..12]
                ),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_train_newer = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[train_newer_1.clone(), train_newer_2.clone()],
                &dispatch_id,
                &client,
                &gh_pending,
                &dep_train_newer,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_train_newer, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == sha),
            "expected MergedAndDone for already-newer deploy train, got {out_train_newer:?}"
        );
        for tid in [&train_newer_1, &train_newer_2] {
            let d = client.task(tid).await.unwrap();
            assert_eq!(d.task.status, TaskStatus::Done);
            assert!(
                d.evidence.iter().any(|e| {
                    e.kind == EvidenceKind::Check
                        && e.value == format!("deploy/upgrade.sh --yes --at-least {sha}")
                        && e.exit_code == Some(0)
                }),
                "{tid} missing --at-least check evidence: {:?}",
                d.evidence
            );
            assert!(
                d.evidence.iter().any(|e| {
                    e.kind == EvidenceKind::Check
                        && e.value
                            .starts_with(&format!("git merge-base --is-ancestor {sha}"))
                        && e.value.contains(&format!("server={}", &newer_sha[..12]))
                        && e.exit_code == Some(0)
                }),
                "{tid} missing mixed-host ancestry check evidence: {:?}",
                d.evidence
            );
        }

        state.shutdown();
        server_handle.abort();
    }

    #[test]
    fn parse_already_satisfied_deploy_extracts_common_sha_or_host_summary() {
        let target = "3a6057ed87947b52f65709a6bc817f85578eea9f";
        let deployed = "22562017fd247b52f65709a6bc817f85578eea9f";

        assert_eq!(
            parse_already_satisfied_deploy("done: the server runs abcdef012345"),
            None
        );

        let same = parse_already_satisfied_deploy(&format!(
            "upgrade to 3a6057ed8794 ({target})\n\
             already satisfied (--at-least): every host runs {deployed} on main (descendant of 3a6057ed8794 via git merge-base --is-ancestor)"
        ))
        .expect("common deployed SHA line must parse");
        assert_eq!(same.deployed_sha.as_deref(), Some(deployed));
        assert_eq!(same.hosts_summary, None);

        let mixed = parse_already_satisfied_deploy(
            "already satisfied (--at-least): every host runs a main commit at or ahead of 3a6057ed8794 (git merge-base --is-ancestor; server=22562017fd24 local=22562017fd24 laptop=3a6057ed8794)",
        )
        .expect("mixed hosts line must parse");
        assert_eq!(mixed.deployed_sha, None);
        assert_eq!(
            mixed.hosts_summary.as_deref(),
            Some("server=22562017fd24 local=22562017fd24 laptop=3a6057ed8794")
        );
    }

    #[tokio::test]
    async fn select_deploy_train_tip_picks_newest_descendant_and_preserves_tie_order() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(repo)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .expect("git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        run_git(&["init", "-b", "main"]);
        std::fs::write(repo.join("f.txt"), "1\n").unwrap();
        run_git(&["add", "f.txt"]);
        run_git(&["commit", "-m", "c1"]);
        let c1 = run_git(&["rev-parse", "HEAD"]);

        std::fs::write(repo.join("f.txt"), "2\n").unwrap();
        run_git(&["commit", "-am", "c2"]);
        let c2 = run_git(&["rev-parse", "HEAD"]);

        std::fs::write(repo.join("f.txt"), "3\n").unwrap();
        run_git(&["commit", "-am", "c3"]);
        let c3 = run_git(&["rev-parse", "HEAD"]);

        // Duplicate tip SHA: must keep the newest (last) index rather than demoting to 0.
        assert_eq!(select_deploy_train_tip(repo, &[&c3, &c3]).await, 1);

        // Out-of-order ready_at where an earlier slot holds the newest descendant commit.
        assert_eq!(select_deploy_train_tip(repo, &[&c3, &c2, &c1]).await, 0);

        // Multiple strict descendants of the last slot: picks the newest descendant, and on
        // duplicate descendants picks the later (newest ready_at) slot.
        assert_eq!(
            select_deploy_train_tip(repo, &[&c2, &c3, &c3, &c1]).await,
            2
        );

        // Already sorted ascending: stays on the last index.
        assert_eq!(select_deploy_train_tip(repo, &[&c1, &c2, &c3]).await, 2);
    }

    #[test]
    fn parse_skipped_upgrade_output_extracts_hosts_and_catch_up_command() {
        let sha = "abcdef0123456789abcdef0123456789abcdef01";

        let full = format!(
            "done: the server runs abcdef012345; device revisions:\n\
               local: abcdef012345 (was 111111111111)\n\
               laptop-a: left out (ssh could not connect)\n\
               laptop-b.ts.net: left out (ssh could not connect)\n\
             left out because ssh could not connect: laptop-a laptop-b.ts.net. \
             Once they answer, run: /opt/repo/deploy/upgrade.sh --config /home/u/.config/agent-board/upgrade.conf --yes {sha}"
        );
        let parsed = parse_skipped_upgrade_output(&full, sha);
        assert_eq!(
            parsed.skipped_hosts,
            vec!["laptop-a".to_owned(), "laptop-b.ts.net".to_owned()]
        );
        assert_eq!(
            parsed.catch_up_command,
            format!(
                "/opt/repo/deploy/upgrade.sh --config /home/u/.config/agent-board/upgrade.conf --yes {sha}"
            )
        );

        let stderr_only = "upgrade: ssh could not connect to box-2 (see above): leaving it out (--skip-unreachable)\n";
        let parsed_stderr = parse_skipped_upgrade_output(stderr_only, sha);
        assert_eq!(parsed_stderr.skipped_hosts, vec!["box-2".to_owned()]);
        assert_eq!(
            parsed_stderr.catch_up_command,
            format!("deploy/upgrade.sh --yes {sha}")
        );

        let empty = parse_skipped_upgrade_output("", sha);
        assert!(empty.skipped_hosts.is_empty());
        assert_eq!(
            empty.catch_up_command,
            format!("deploy/upgrade.sh --yes {sha}")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn real_upgrade_deployer_passes_flags_handles_at_least_fallback_and_preserves_summaries()
    {
        let dir = tempfile::tempdir().unwrap();
        let deploy_dir = dir.path().join("deploy");
        std::fs::create_dir_all(&deploy_dir).unwrap();
        let args_file = dir.path().join("args.txt");
        let script = deploy_dir.join("upgrade.sh");
        crate::test_script::write_script(
            &script,
            &format!(
                "#!/bin/sh\nprintf '%s' \"$*\" > '{}'\necho ok\n",
                args_file.display()
            ),
        );
        let sha = "abcdef0123456789abcdef0123456789abcdef01";
        let out = RealUpgradeDeployer
            .run_upgrade(dir.path(), sha)
            .await
            .unwrap();
        assert_eq!(out.exit_code, 0);
        assert_eq!(
            std::fs::read_to_string(&args_file).unwrap(),
            format!("--yes --skip-unreachable --no-restart-local --at-least {sha}")
        );

        // Older `deploy/upgrade.sh` without `--at-least` retries once without `--at-least`.
        let calls_file = dir.path().join("calls.txt");
        crate::test_script::write_script(
            &script,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nfor a in \"$@\"; do\n  if [ \"$a\" = \"--at-least\" ]; then\n    echo 'upgrade: unknown option --at-least: see --help' >&2\n    exit 1\n  fi\ndone\necho fallback-ok\n",
                calls_file.display()
            ),
        );
        let out_fallback = RealUpgradeDeployer
            .run_upgrade(dir.path(), sha)
            .await
            .unwrap();
        assert_eq!(out_fallback.exit_code, 0);
        assert!(out_fallback.output_tail.contains("fallback-ok"));
        assert_eq!(
            std::fs::read_to_string(&calls_file).unwrap(),
            format!(
                "--yes --skip-unreachable --no-restart-local --at-least {sha}\n\
                 --yes --skip-unreachable --no-restart-local {sha}\n"
            )
        );

        // On exit 0 with `--at-least` satisfaction, heavy stderr noise must NOT truncate
        // stdout's `already satisfied (--at-least): ...` summary line.
        let noisy_stderr = "Warning: Permanently added host key\n".repeat(40);
        let newer = "22562017fd247b52f65709a6bc817f85578eea9f";
        crate::test_script::write_script(
            &script,
            &format!(
                "#!/bin/sh\n\
                 printf '%s' '{noisy_stderr}' >&2\n\
                 echo 'already satisfied (--at-least): every host runs {newer} on main (descendant of abcdef012345 via git merge-base --is-ancestor)'\n\
                 exit 0\n"
            ),
        );
        let out_at_least = RealUpgradeDeployer
            .run_upgrade(dir.path(), sha)
            .await
            .unwrap();
        assert_eq!(out_at_least.exit_code, 0);
        let parsed_sat = parse_already_satisfied_deploy(&out_at_least.output_tail)
            .expect("must preserve already-satisfied line despite noisy stderr");
        assert_eq!(parsed_sat.deployed_sha.as_deref(), Some(newer));

        // On exit 3, heavy stderr (such as `cargo install` progress output) must NOT
        // truncate stdout's `left out because ssh could not connect: ...` summary line.
        let noisy_stderr = "Compiling board v0.1.0\n".repeat(40);
        let catch_up = format!(
            "{} --config /etc/agent-board/upgrade.conf --yes {sha}",
            script.display()
        );
        crate::test_script::write_script(
            &script,
            &format!(
                "#!/bin/sh\n\
                 printf '%s' '{noisy_stderr}' >&2\n\
                 echo 'done: the server runs abcdef012345; device revisions:'\n\
                 echo '  local: abcdef012345 (was 111111111111)'\n\
                 echo '  asleep-mac: left out (ssh could not connect)'\n\
                 echo 'left out because ssh could not connect: asleep-mac. Once they answer, run: {catch_up}'\n\
                 exit 3\n"
            ),
        );
        let out3 = RealUpgradeDeployer
            .run_upgrade(dir.path(), sha)
            .await
            .unwrap();
        assert_eq!(out3.exit_code, 3);
        let parsed = parse_skipped_upgrade_output(&out3.output_tail, sha);
        assert_eq!(parsed.skipped_hosts, vec!["asleep-mac".to_owned()]);
        assert_eq!(parsed.catch_up_command, catch_up);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_script_timeout_sends_sigterm_to_process_group_so_trap_runs() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("slow-upgrade.sh");
        let ready = dir.path().join("traps-ready");
        let marker = dir.path().join("lock-released");
        crate::test_script::write_script(
            &script,
            &format!(
                "#!/bin/sh\n\
                 release() {{ echo released > \"{}\"; }}\n\
                 trap release EXIT\n\
                 trap 'exit 130' TERM\n\
                 sleep 30 &\n\
                 child=$!\n\
                 : > \"{}\"\n\
                 wait \"$child\"\n",
                marker.display(),
                ready.display(),
            ),
        );
        // Wait for the script to install its traps and spawn its child process before triggering
        // timeout, so parallel workspace CPU contention cannot deliver SIGTERM before `/bin/sh`
        // finishes trap setup.
        let ready_for_trigger = ready.clone();
        let err = RealUpgradeDeployer::run_script_with_timeout_trigger(
            &script,
            dir.path(),
            &[],
            Duration::from_secs(1),
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
                while !ready_for_trigger.exists() {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "slow upgrade script did not finish trap setup within 15s"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
            Duration::from_secs(5),
        )
        .await
        .expect_err("slow upgrade script must time out");
        assert!(err.to_string().contains("timed out"), "{err:#}");
        assert_eq!(
            std::fs::read_to_string(&marker)
                .expect("SIGTERM trap must run to release server lock before timeout returns")
                .trim(),
            "released"
        );

        // Also exercise the Duration-based `run_script_with_timeout` wrapper directly.
        let sleep_script = dir.path().join("sleep-only.sh");
        crate::test_script::write_script(&sleep_script, "#!/bin/sh\nexec sleep 30\n");
        let dur_err = RealUpgradeDeployer::run_script_with_timeout(
            &sleep_script,
            dir.path(),
            &[],
            Duration::from_millis(50),
            Duration::from_secs(5),
        )
        .await
        .expect_err("sleeping script must time out via run_script_with_timeout");
        assert!(dur_err.to_string().contains("timed out"), "{dur_err:#}");
    }

    #[tokio::test]
    async fn deterministic_deploy_defers_on_lock_contention_and_handles_fresh_tip_ci() {
        use std::sync::{Arc, Mutex};

        use board_proto::{
            AddNote, AgentRole, BoardSlug, CreateBoard, CreateRun, CreateTask, DeviceName,
            Priority, RegisterAgent, Runtime, UpdateRun,
        };
        use board_server::{AppState, Clock as _, Db, ManualClock, ServerConfig};

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock.clone());
        let dev: DeviceName = "mac-deploy".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base = format!("http://{addr}");
        let dispatch_id: AgentId = "dispatch:mac-deploy".parse().unwrap();
        let worker_id: AgentId = "t3:worker-deploy-fix".parse().unwrap();
        let reviewer_id: AgentId = "t3:reviewer-deploy-fix".parse().unwrap();
        let board_slug: BoardSlug = "agent-board".parse().unwrap();
        let repo = "github.com/example/agent-board";

        let client = Client::new(&base, token.clone(), Some(dispatch_id.clone()), None).unwrap();
        let worker_client =
            Client::new(&base, token.clone(), Some(worker_id.clone()), None).unwrap();
        let reviewer_client = Client::new(&base, token, Some(reviewer_id.clone()), None).unwrap();

        for (c, aid, role) in [
            (&client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
            (&reviewer_client, &reviewer_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: aid.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some(repo.into()),
                branch: Some("main".into()),
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = client
            .create_board(&CreateBoard {
                slug: board_slug.clone(),
                title: "agent-board".into(),
                goal: "Ship".into(),
                repos: vec![repo.into()],
                autopilot: true,
                temporary: false,
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();

        const SHA_OLD: &str = "1111111111111111111111111111111111111111";
        const SHA_TIP: &str = "2222222222222222222222222222222222222222";
        const PR_OLD: &str = "https://github.com/example/agent-board/pull/901";
        const PR_TIP: &str = "https://github.com/example/agent-board/pull/902";

        let setup_merged_task = |title: &str, pr_url: &str, merge_sha: &str| {
            let worker_client = worker_client.clone();
            let reviewer_client = reviewer_client.clone();
            let client = client.clone();
            let board_slug = board_slug.clone();
            let worker_id = worker_id.clone();
            let reviewer_id = reviewer_id.clone();
            let dispatch_id = dispatch_id.clone();
            let dev = dev.clone();
            let title = title.to_owned();
            let pr_url = pr_url.to_owned();
            let merge_sha = merge_sha.to_owned();
            async move {
                let task = worker_client
                    .create_task(&CreateTask {
                        board: board_slug.clone(),
                        title,
                        body: "Deploy".into(),
                        acceptance: "deploy/upgrade.sh --yes".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: worker_id.clone(),
                        repo: Some(repo.into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                worker_client
                    .update_task(
                        &task.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: task.version,
                            status: Some(TaskStatus::Review),
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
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
                    .unwrap();
                let run = client
                    .create_run(&CreateRun {
                        task_id: Some(task.id.clone()),
                        board: Some(board_slug.clone()),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(reviewer_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(180),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: Some("review".into()),
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: vec![],
                    })
                    .await
                    .unwrap();
                let pass = reviewer_client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: reviewer_id.clone(),
                            kind: NoteKind::Decision,
                            text: format!(
                                "review: pass. Verified.\ncheck: cargo test => 0\nafter merge: deploy/upgrade.sh --yes\nhead: {merge_sha}\npr: {pr_url}"
                            ),
                        },
                    )
                    .await
                    .unwrap();
                client
                    .update_run(
                        &run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                let ready = format!(
                    "{AFTER_MERGE_READY_NOTE} (pass #{}):\npr: {pr_url}\ncommit: {merge_sha}\nbase: main\nleft: deploy/upgrade.sh --yes",
                    pass.id
                );
                client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: dispatch_id,
                            kind: NoteKind::Note,
                            text: ready,
                        },
                    )
                    .await
                    .unwrap();
                task.id
            }
        };

        // 1. Server upgrade lock contention defers within PR_HOLD_WAIT instead of LLM fallback.
        let t_lock = setup_merged_task("Lock contention task", PR_OLD, SHA_OLD).await;
        struct MapGh {
            checks: BTreeMap<String, Checks>,
        }
        impl Gh for MapGh {
            fn view<'a>(&'a self, _: &'a Path, url: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
                let url = url.to_owned();
                let sha = if url.ends_with("/901") {
                    SHA_OLD
                } else {
                    SHA_TIP
                };
                Box::pin(async move {
                    Ok(PullRequest {
                        url,
                        state: PrState::Merged,
                        draft: false,
                        base_ref: "main".into(),
                        head_ref: "branch".into(),
                        head_oid: sha.into(),
                        cross_repository: false,
                        merge_commit: Some(sha.into()),
                        merge_state: crate::gh::MergeState::Clean,
                        draft_mergeable: false,
                        review_decision: crate::gh::ReviewDecision::Approved,
                        checks: Checks::Passed,
                        passed_checks: vec!["rust".into()],
                        billing_refused_checks: Vec::new(),
                    })
                })
            }
            fn ready<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn merge<'a>(
                &'a self,
                _: &'a Path,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
                Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
            }
            fn update_branch<'a>(
                &'a self,
                _: &'a Path,
                _: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
                Box::pin(async { Ok(crate::gh::Updated::Done) })
            }
            fn commit_check_status<'a>(
                &'a self,
                _: &'a Path,
                _: Option<&'a str>,
                sha: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Checks>> {
                let status = self.checks.get(sha).cloned().unwrap_or(Checks::Passed);
                Box::pin(async move { Ok(status) })
            }
        }
        struct LockBusyDeployer {
            calls: Mutex<Vec<String>>,
        }
        impl UpgradeDeployer for LockBusyDeployer {
            fn run_upgrade<'a>(
                &'a self,
                _: &'a Path,
                sha: &'a str,
            ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
                self.calls.lock().unwrap().push(sha.to_owned());
                Box::pin(async {
                    Ok(UpgradeRunOutput {
                        exit_code: 1,
                        output_tail: "upgrade: upgrade 20261222T111518Z-64368 holds /opt/agent-board/.git/agent-board-upgrade.lock\nupgrade: could not take the upgrade lock on board-host".into(),
                    })
                })
            }
        }
        let gh_all_pass = MapGh {
            checks: BTreeMap::from([
                (SHA_OLD.to_owned(), Checks::Passed),
                (SHA_TIP.to_owned(), Checks::Passed),
            ]),
        };
        let busy_deployer = LockBusyDeployer {
            calls: Mutex::new(Vec::new()),
        };
        let runner = DeterministicRunner::new();
        let mut merges = BTreeMap::new();
        let proj = dir.path().to_path_buf();
        let out_lock = runner
            .execute_merge_with_deployer(
                &board,
                &t_lock,
                &dispatch_id,
                &client,
                &gh_all_pass,
                &busy_deployer,
                |_| proj.clone(),
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_lock, MergeOutcome::Deferred { ref reason, .. } if reason.contains("upgrade lock is busy")),
            "lock contention within PR_HOLD_WAIT must defer without LLM fallback: {out_lock:?}"
        );
        let d_lock = client.task(&t_lock).await.unwrap();
        assert!(
            !d_lock
                .notes
                .iter()
                .any(|n| n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX)),
            "deferred lock contention must not post fallback finding note"
        );
        assert!(
            !is_upgrade_lock_contention(
                "upgrade: could not release the lock: remove /opt/agent-board/.git/agent-board-upgrade.lock on board-host"
            ),
            "post-failure unlock errors must NOT be misclassified as lock contention"
        );

        // 2. Deploy train with an older member (>DEPLOY_IMAGE_WAIT) and a freshly merged tip
        //    (<DEPLOY_IMAGE_WAIT, CI pending): must NOT falsely report tip_sha CI timed out;
        //    deploys the newest green commit instead.
        let t_old = setup_merged_task("Old train member", PR_OLD, SHA_OLD).await;
        clock.advance(DEPLOY_IMAGE_WAIT + chrono::TimeDelta::minutes(5));
        let t_new = setup_merged_task("Fresh train tip", PR_TIP, SHA_TIP).await;
        let now_after = clock.now();

        let gh_old_green_tip_pending = MapGh {
            checks: BTreeMap::from([
                (SHA_OLD.to_owned(), Checks::Passed),
                (SHA_TIP.to_owned(), Checks::Pending),
            ]),
        };
        struct RecordingOkDeployer {
            calls: Mutex<Vec<String>>,
        }
        impl UpgradeDeployer for RecordingOkDeployer {
            fn run_upgrade<'a>(
                &'a self,
                _: &'a Path,
                sha: &'a str,
            ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
                self.calls.lock().unwrap().push(sha.to_owned());
                Box::pin(async {
                    Ok(UpgradeRunOutput {
                        exit_code: 0,
                        output_tail: "ok".into(),
                    })
                })
            }
        }
        let ok_deployer = RecordingOkDeployer {
            calls: Mutex::new(Vec::new()),
        };
        let out_train = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[t_old.clone(), t_new.clone()],
                &dispatch_id,
                &client,
                &gh_old_green_tip_pending,
                &ok_deployer,
                |_| proj.clone(),
                &mut merges,
                now_after,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_train, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == SHA_OLD),
            "train must deploy newest green commit SHA_OLD instead of timing out fresh tip: {out_train:?}"
        );
        assert_eq!(*ok_deployer.calls.lock().unwrap(), vec![SHA_OLD.to_owned()]);
        assert_eq!(
            client.task(&t_old).await.unwrap().task.status,
            TaskStatus::Done
        );
        assert_eq!(
            client.task(&t_new).await.unwrap().task.status,
            TaskStatus::Review,
            "newer pending task must remain in review for the next deploy train"
        );

        state.shutdown();
        server_handle.abort();
    }

    #[test]
    fn merge_outcome_poll_preserves_branch_updated_across_pending_and_clears_on_failure() {
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-22T15:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let t_later = t0 + chrono::TimeDelta::minutes(30);
        let t1 = t_later + chrono::TimeDelta::seconds(60);
        let t2 = t1 + chrono::TimeDelta::seconds(60);
        let t3 = t2 + chrono::TimeDelta::seconds(60);

        // Even if the PR already parked on `aaa111` for 30 minutes, calling `update-branch`
        // (which still reports pre-update `head_oid` `aaa111`) resets `first_deferred_at` and
        // `poll_count` to 1 so the 25m active-head serialization window starts fresh.
        let o0 = MergeOutcome::Deferred {
            reason: "checks still pending".to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(None, t0);
        let o1 = MergeOutcome::Deferred {
            reason: "updated PR branch from base; waiting for checks".to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&o0), t_later);
        assert_eq!(o1["branch_updated"], json!(true));
        assert_eq!(o1["poll_count"], json!(1));
        assert_eq!(o1["first_deferred_at"], json!(t_later.to_rfc3339()));

        // GitHub advances PR head to the new merge commit; checks are still pending ->
        // `branch_updated` stays true so the server keeps serializing sibling PRs.
        let o2 = MergeOutcome::Deferred {
            reason: "checks still pending".to_owned(),
            pr_head_sha: Some("bbb222".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&o1), t1);
        assert_eq!(o2["branch_updated"], json!(true));
        assert_eq!(o2["poll_count"], json!(1));
        assert_eq!(o2["prev_pr_head_sha"], json!("aaa111"));

        let o3 = MergeOutcome::Deferred {
            reason: "checks still pending".to_owned(),
            pr_head_sha: Some("bbb222".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&o2), t2);
        assert_eq!(o3["branch_updated"], json!(true));
        assert_eq!(o3["poll_count"], json!(2));

        // Once checks fail, `branch_updated` is cleared so sibling PRs can advance immediately.
        let o4 = MergeOutcome::Deferred {
            reason: "checks failed on bbb222: rust".to_owned(),
            pr_head_sha: Some("bbb222".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&o3), t3);
        assert!(
            o4.get("branch_updated").is_none(),
            "checks failed must clear branch_updated: {o4}"
        );
    }

    #[test]
    fn merge_outcome_poll_does_not_escalate_poll_count_on_computing_mergeability() {
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-25T05:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let t1 = t0 + chrono::TimeDelta::seconds(30);
        let t2 = t1 + chrono::TimeDelta::seconds(30);

        // First poll hitting Unknown records poll_count=1, unknown_polls=1.
        let first = MergeOutcome::Deferred {
            reason: MERGE_REASON_COMPUTING_MERGEABILITY.to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(None, t0);
        assert_eq!(first["poll_count"], json!(1));
        assert_eq!(first["unknown_polls"], json!(1));
        assert_eq!(first["reason"], json!(MERGE_REASON_COMPUTING_MERGEABILITY));

        // Subsequent Unknown poll does NOT escalate poll_count (stays 1) while tracking
        // consecutive unknown_polls (2) so server-side cooldown can back off if UNKNOWN persists.
        let repeat = MergeOutcome::Deferred {
            reason: MERGE_REASON_COMPUTING_MERGEABILITY.to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&first), t1);
        assert_eq!(repeat["poll_count"], json!(1));
        assert_eq!(repeat["unknown_polls"], json!(2));

        // Active branch_updated head hitting Unknown preserves branch_updated=true, keeps
        // its existing poll_count unchanged, and starts unknown_polls at 1.
        let updated = MergeOutcome::Deferred {
            reason: "updated PR branch from base; waiting for checks".to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(None, t0);
        let pending = MergeOutcome::Deferred {
            reason: "checks still pending".to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&updated), t1);
        assert_eq!(pending["poll_count"], json!(2));
        let unknown_after_update = MergeOutcome::Deferred {
            reason: MERGE_REASON_COMPUTING_MERGEABILITY.to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&pending), t2);
        assert_eq!(unknown_after_update["branch_updated"], json!(true));
        assert_eq!(unknown_after_update["poll_count"], json!(2));
        assert_eq!(unknown_after_update["unknown_polls"], json!(1));

        // Active branch_updated head hitting Merge already in progress preserves
        // branch_updated=true so it keeps its active-head slot until GitHub finishes merging.
        let in_progress_after_update = MergeOutcome::Deferred {
            reason: MERGE_REASON_ALREADY_IN_PROGRESS.to_owned(),
            pr_head_sha: Some("aaa111".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&unknown_after_update), t2);
        assert_eq!(in_progress_after_update["branch_updated"], json!(true));
    }

    #[tokio::test]
    async fn deterministic_deploy_resolves_green_main_descendant_and_tolerates_cancelled_and_90m_wait()
     {
        use std::process::Command;
        use std::sync::{Arc, Mutex};

        use board_proto::{
            AddNote, AgentRole, BoardSlug, CreateBoard, CreateRun, CreateTask, DeviceName,
            Priority, RegisterAgent, Runtime, UpdateRun,
        };
        use board_server::{AppState, Clock as _, Db, ManualClock, ServerConfig};

        // Build a real local git repository with `origin/main` having C1 -> C2 -> C3 so
        // `git merge-base --is-ancestor` and `git rev-parse origin/main` run for real.
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("repo");
        assert!(
            Command::new("git")
                .args(["init", "--bare", "--initial-branch=main"])
                .arg(&bare)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["clone"])
                .arg(&bare)
                .arg(&work)
                .status()
                .unwrap()
                .success()
        );
        let git = |args: &[&str]| -> String {
            let out = Command::new("git")
                .current_dir(&work)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        let commit_file = |name: &str, body: &str| -> String {
            std::fs::write(work.join(name), body).unwrap();
            git(&["add", name]);
            git(&["commit", "-m", name]);
            git(&["push", "origin", "HEAD:main"]);
            git(&["rev-parse", "HEAD"])
        };
        let sha1 = commit_file("c1.txt", "one\n");
        let sha2 = commit_file("c2.txt", "two\n");
        let sha3 = commit_file("c3.txt", "three\n");

        let db_path = tmp.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock.clone());
        let dev: DeviceName = "mac-pro".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base = format!("http://{addr}");
        let dispatch_id: AgentId = "dispatch:mac-pro".parse().unwrap();
        let worker_id: AgentId = "t3:desc-worker".parse().unwrap();
        let reviewer_id: AgentId = "t3:desc-reviewer".parse().unwrap();
        let board_slug: BoardSlug = "schedci".parse().unwrap();
        let repo = "github.com/o/r";

        let client = Client::new(&base, token.clone(), Some(dispatch_id.clone()), None).unwrap();
        let worker_client =
            Client::new(&base, token.clone(), Some(worker_id.clone()), None).unwrap();
        let reviewer_client = Client::new(&base, token, Some(reviewer_id.clone()), None).unwrap();

        for (c, aid, role) in [
            (&client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
            (&reviewer_client, &reviewer_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: aid.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some(repo.into()),
                branch: Some("main".into()),
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = client
            .create_board(&CreateBoard {
                slug: board_slug.clone(),
                title: "Scheduled CI Deploy".into(),
                goal: "Ship".into(),
                repos: vec![repo.into()],
                autopilot: true,
                temporary: false,
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();

        let setup_merged_task = |title: &str, pr_url: &str, sha: &str| {
            let worker_client = worker_client.clone();
            let reviewer_client = reviewer_client.clone();
            let client = client.clone();
            let board_slug = board_slug.clone();
            let worker_id = worker_id.clone();
            let reviewer_id = reviewer_id.clone();
            let dispatch_id = dispatch_id.clone();
            let dev = dev.clone();
            let title = title.to_owned();
            let pr_url = pr_url.to_owned();
            let sha = sha.to_owned();
            async move {
                let task = worker_client
                    .create_task(&CreateTask {
                        board: board_slug.clone(),
                        title,
                        body: "Deploy".into(),
                        acceptance: "deploy/upgrade.sh --yes".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: worker_id.clone(),
                        repo: Some(repo.into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                worker_client
                    .update_task(
                        &task.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: task.version,
                            status: Some(TaskStatus::Review),
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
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
                    .unwrap();
                let run = client
                    .create_run(&CreateRun {
                        task_id: Some(task.id.clone()),
                        board: Some(board_slug.clone()),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(reviewer_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(180),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: Some("review".into()),
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: vec![],
                    })
                    .await
                    .unwrap();
                let pass = reviewer_client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: reviewer_id.clone(),
                            kind: NoteKind::Decision,
                            text: format!(
                                "review: pass. Clean.\npr: {pr_url}\nafter merge: deploy/upgrade.sh --yes"
                            ),
                        },
                    )
                    .await
                    .unwrap();
                client
                    .update_run(
                        &run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: dispatch_id,
                            kind: NoteKind::Note,
                            text: format!(
                                "{AFTER_MERGE_READY_NOTE} (pass #{}):\npr: {pr_url}\ncommit: {sha}\nbase: main\nleft: deploy/upgrade.sh --yes",
                                pass.id
                            ),
                        },
                    )
                    .await
                    .unwrap();
                task.id
            }
        };

        struct DescGh {
            checks: BTreeMap<String, Checks>,
            successful_shas: Vec<String>,
        }
        impl Gh for DescGh {
            fn view<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
                Box::pin(async { bail!("unexpected view") })
            }
            fn ready<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn update_branch<'a>(
                &'a self,
                _: &'a Path,
                _: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
                Box::pin(async { Ok(crate::gh::Updated::Done) })
            }
            fn merge<'a>(
                &'a self,
                _: &'a Path,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
                Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
            }
            fn commit_check_status<'a>(
                &'a self,
                _: &'a Path,
                _: Option<&'a str>,
                sha: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Checks>> {
                let res = self.checks.get(sha).cloned().unwrap_or(Checks::Pending);
                Box::pin(async move { Ok(res) })
            }
            fn recent_successful_workflow_shas<'a>(
                &'a self,
                _: &'a Path,
                _: Option<&'a str>,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Vec<String>>> {
                let shas = self.successful_shas.clone();
                Box::pin(async move { Ok(shas) })
            }
        }
        struct RecordingDeployer {
            calls: Mutex<Vec<String>>,
        }
        impl UpgradeDeployer for RecordingDeployer {
            fn run_upgrade<'a>(
                &'a self,
                _: &'a Path,
                sha: &'a str,
            ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
                self.calls.lock().unwrap().push(sha.to_owned());
                Box::pin(async {
                    Ok(UpgradeRunOutput {
                        exit_code: 0,
                        output_tail: "ok".into(),
                    })
                })
            }
        }

        let runner = DeterministicRunner::new();
        let mut merges = BTreeMap::new();

        // 1. Single-task deploy: C1 has no image (scheduled CI didn't run on intermediate commit),
        //    but strict descendant C3 on origin/main has a green `image` -> deploys C3 & closes!
        let t_single = setup_merged_task(
            "Single intermediate",
            "https://github.com/o/r/pull/1",
            &sha1,
        )
        .await;
        let gh_c3_green = DescGh {
            checks: BTreeMap::from([
                (sha1.clone(), Checks::Pending),
                (sha3.clone(), Checks::Passed),
            ]),
            successful_shas: vec![sha3.clone()],
        };
        let dep1 = RecordingDeployer {
            calls: Mutex::new(Vec::new()),
        };
        let out1 = runner
            .execute_deploy_train_with_deployer(
                &board,
                std::slice::from_ref(&t_single),
                &dispatch_id,
                &client,
                &gh_c3_green,
                &dep1,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out1, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == &sha3),
            "single intermediate task must deploy green descendant C3: {out1:?}"
        );
        assert_eq!(*dep1.calls.lock().unwrap(), vec![sha3.clone()]);
        assert_eq!(
            client.task(&t_single).await.unwrap().task.status,
            TaskStatus::Done
        );

        // 2. Multi-task train [C1, C2]: C2 was superseded & cancelled behind origin/main (C3),
        //    and C3 is still Pending. Even at +45m (> old 30m PR_HOLD_WAIT, < 90m DEPLOY_IMAGE_WAIT),
        //    must defer cleanly instead of falsely falling back to LLM judge!
        let t_a = setup_merged_task("Train A", "https://github.com/o/r/pull/2", &sha1).await;
        let t_b = setup_merged_task("Train B", "https://github.com/o/r/pull/3", &sha2).await;
        clock.advance(chrono::TimeDelta::minutes(45));
        let gh_superseded = DescGh {
            checks: BTreeMap::from([
                (sha1.clone(), Checks::Pending),
                (
                    sha2.clone(),
                    Checks::Failed(vec!["rust (cancelled)".to_owned()]),
                ),
                (sha3.clone(), Checks::Pending),
            ]),
            successful_shas: Vec::new(),
        };
        let dep2 = RecordingDeployer {
            calls: Mutex::new(Vec::new()),
        };
        let out2 = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[t_a.clone(), t_b.clone()],
                &dispatch_id,
                &client,
                &gh_superseded,
                &dep2,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out2, MergeOutcome::Deferred { .. }),
            "superseded cancelled tip behind pending origin/main must defer within 90m wait: {out2:?}"
        );
        assert!(dep2.calls.lock().unwrap().is_empty());

        // 3. Once C3 turns green on scheduled CI, the same train [C1, C2] deploys C3 ONCE and
        //    closes BOTH tasks!
        let out3 = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[t_a.clone(), t_b.clone()],
                &dispatch_id,
                &client,
                &gh_c3_green,
                &dep2,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out3, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == &sha3),
            "train [C1, C2] must deploy green descendant C3: {out3:?}"
        );
        assert_eq!(*dep2.calls.lock().unwrap(), vec![sha3.clone()]);
        assert_eq!(
            client.task(&t_a).await.unwrap().task.status,
            TaskStatus::Done
        );
        assert_eq!(
            client.task(&t_b).await.unwrap().task.status,
            TaskStatus::Done
        );

        // 4. A real failure (non-cancelled) with no green descendant still falls back immediately.
        let t_fail = setup_merged_task("Real fail", "https://github.com/o/r/pull/4", &sha3).await;
        let gh_real_fail = DescGh {
            checks: BTreeMap::from([(
                sha3.clone(),
                Checks::Failed(vec!["image (failure)".to_owned()]),
            )]),
            successful_shas: Vec::new(),
        };
        let out4 = runner
            .execute_deploy_train_with_deployer(
                &board,
                std::slice::from_ref(&t_fail),
                &dispatch_id,
                &client,
                &gh_real_fail,
                &dep2,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out4, MergeOutcome::FallbackToAfterMergeJudge { .. }),
            "real image failure with no green descendant must fall back to LLM judge: {out4:?}"
        );

        state.shutdown();
        server_handle.abort();
    }

    #[test]
    fn classify_workflow_main_ci_mode_handles_yaml_variants_and_repo_ci_yml() {
        assert_eq!(
            classify_workflow_main_ci_mode(include_str!("../../../.github/workflows/ci.yml")),
            MainCiTriggerMode::ManualOnly,
            "this repository's .github/workflows/ci.yml must classify as ManualOnly"
        );
        assert_eq!(
            classify_workflow_main_ci_mode(
                "name: CI\non:\n  pull_request:\n  workflow_dispatch:\njobs:\n  rust: {}\n"
            ),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode(
                "name: CI\n\"on\":\n  # schedule:\n  #   - cron: '*/30 * * * *'\n  pull_request:\n  workflow_dispatch:\n    inputs:\n      ref:\n        description: target\n"
            ),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode("on: [pull_request, workflow_dispatch]\njobs: {}\n"),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode("on: workflow_dispatch\n"),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode("on: { pull_request: {}, workflow_dispatch: {} }\n"),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode(
                "on: {\n  pull_request: { branches: [main] },\n  workflow_dispatch: {}\n}\n"
            ),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode("on:\n- pull_request\n- workflow_dispatch\njobs: {}\n"),
            MainCiTriggerMode::ManualOnly
        );
        assert_eq!(
            classify_workflow_main_ci_mode(
                "name: CI\non:\n  schedule:\n    - cron: \"*/30 * * * *\"\n  pull_request:\n  workflow_dispatch:\n"
            ),
            MainCiTriggerMode::Automatic
        );
        assert_eq!(
            classify_workflow_main_ci_mode(
                "name: CI\non:\n  push:\n    branches: [main]\n  pull_request:\n  workflow_dispatch:\n"
            ),
            MainCiTriggerMode::Automatic
        );
        assert_eq!(
            classify_workflow_main_ci_mode("on: [push, pull_request, workflow_dispatch]\n"),
            MainCiTriggerMode::Automatic
        );
        assert_eq!(
            classify_workflow_main_ci_mode("name: empty\njobs: {}\n"),
            MainCiTriggerMode::Automatic
        );
    }

    #[tokio::test]
    async fn deterministic_deploy_waits_passively_without_llm_fallback_when_main_ci_is_manual_only()
    {
        use std::process::Command;
        use std::sync::{Arc, Mutex};

        use board_proto::{
            AddNote, AgentRole, BoardSlug, CreateBoard, CreateRun, CreateTask, DeviceName,
            Priority, RegisterAgent, Runtime, UpdateRun,
        };
        use board_server::{AppState, Clock as _, Db, ManualClock, ServerConfig};

        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("repo");
        assert!(
            Command::new("git")
                .args(["init", "--bare", "--initial-branch=main"])
                .arg(&bare)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["clone"])
                .arg(&bare)
                .arg(&work)
                .status()
                .unwrap()
                .success()
        );
        let git = |args: &[&str]| -> String {
            let out = Command::new("git")
                .current_dir(&work)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        let commit_ci = |ci_yaml: &str, marker: &str| -> String {
            let wf_dir = work.join(".github/workflows");
            std::fs::create_dir_all(&wf_dir).unwrap();
            std::fs::write(wf_dir.join("ci.yml"), ci_yaml).unwrap();
            std::fs::write(work.join(marker), format!("{marker}\n")).unwrap();
            git(&["add", "."]);
            git(&["commit", "-m", marker]);
            git(&["push", "origin", "HEAD:main"]);
            git(&["rev-parse", "HEAD"])
        };

        let scheduled_ci = "name: CI\non:\n  schedule:\n    - cron: '*/30 * * * *'\n  pull_request:\n  workflow_dispatch:\n";
        let manual_ci = "name: CI\non:\n  pull_request:\n  workflow_dispatch:\n";

        let sha1 = commit_ci(scheduled_ci, "c1.txt");
        let sha2 = commit_ci(manual_ci, "c2.txt");
        let sha3 = commit_ci(manual_ci, "c3.txt");
        // Check out the older `sha1` locally (which still had `schedule:`) so this test also
        // verifies `detect_main_ci_trigger_mode` reads `origin/main:.github/workflows/ci.yml`
        // rather than a stale local checkout.
        git(&["checkout", "--quiet", &sha1]);

        let db_path = tmp.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock.clone());
        let dev: DeviceName = "mac-pro".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base = format!("http://{addr}");
        let dispatch_id: AgentId = "dispatch:mac-pro".parse().unwrap();
        let worker_id: AgentId = "t3:manual-worker".parse().unwrap();
        let reviewer_id: AgentId = "t3:manual-reviewer".parse().unwrap();
        let board_slug: BoardSlug = "manualci".parse().unwrap();
        let repo = "github.com/o/r";

        let client = Client::new(&base, token.clone(), Some(dispatch_id.clone()), None).unwrap();
        let worker_client =
            Client::new(&base, token.clone(), Some(worker_id.clone()), None).unwrap();
        let reviewer_client = Client::new(&base, token, Some(reviewer_id.clone()), None).unwrap();

        for (c, aid, role) in [
            (&client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
            (&reviewer_client, &reviewer_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: aid.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some(repo.into()),
                branch: Some("main".into()),
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = client
            .create_board(&CreateBoard {
                slug: board_slug.clone(),
                title: "Manual CI Deploy".into(),
                goal: "Ship".into(),
                repos: vec![repo.into()],
                autopilot: true,
                temporary: false,
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();

        let setup_merged_task = |title: &str, pr_url: &str, sha: &str| {
            let worker_client = worker_client.clone();
            let reviewer_client = reviewer_client.clone();
            let client = client.clone();
            let board_slug = board_slug.clone();
            let worker_id = worker_id.clone();
            let reviewer_id = reviewer_id.clone();
            let dispatch_id = dispatch_id.clone();
            let dev = dev.clone();
            let title = title.to_owned();
            let pr_url = pr_url.to_owned();
            let sha = sha.to_owned();
            async move {
                let task = worker_client
                    .create_task(&CreateTask {
                        board: board_slug.clone(),
                        title,
                        body: "Deploy".into(),
                        acceptance: "deploy/upgrade.sh --yes".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: worker_id.clone(),
                        repo: Some(repo.into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                worker_client
                    .update_task(
                        &task.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: task.version,
                            status: Some(TaskStatus::Review),
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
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
                    .unwrap();
                let run = client
                    .create_run(&CreateRun {
                        task_id: Some(task.id.clone()),
                        board: Some(board_slug.clone()),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(reviewer_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(180),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: Some("review".into()),
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: vec![],
                    })
                    .await
                    .unwrap();
                let pass = reviewer_client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: reviewer_id.clone(),
                            kind: NoteKind::Decision,
                            text: format!(
                                "review: pass. Clean.\npr: {pr_url}\nafter merge: deploy/upgrade.sh --yes"
                            ),
                        },
                    )
                    .await
                    .unwrap();
                client
                    .update_run(
                        &run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: dispatch_id,
                            kind: NoteKind::Note,
                            text: format!(
                                "{AFTER_MERGE_READY_NOTE} (pass #{}):\npr: {pr_url}\ncommit: {sha}\nbase: main\nleft: deploy/upgrade.sh --yes",
                                pass.id
                            ),
                        },
                    )
                    .await
                    .unwrap();
                task.id
            }
        };

        struct ManualCiGh {
            checks: BTreeMap<String, Checks>,
            successful_shas: Vec<String>,
        }
        impl Gh for ManualCiGh {
            fn view<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<PullRequest>> {
                Box::pin(async { bail!("unexpected view") })
            }
            fn ready<'a>(&'a self, _: &'a Path, _: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn update_branch<'a>(
                &'a self,
                _: &'a Path,
                _: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
                Box::pin(async { Ok(crate::gh::Updated::Done) })
            }
            fn merge<'a>(
                &'a self,
                _: &'a Path,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
                Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
            }
            fn commit_check_status<'a>(
                &'a self,
                _: &'a Path,
                _: Option<&'a str>,
                sha: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Checks>> {
                let res = self.checks.get(sha).cloned().unwrap_or(Checks::Pending);
                Box::pin(async move { Ok(res) })
            }
            fn recent_successful_workflow_shas<'a>(
                &'a self,
                _: &'a Path,
                _: Option<&'a str>,
                _: &'a str,
                _: &'a str,
            ) -> BoxFuture<'a, Result<Vec<String>>> {
                let shas = self.successful_shas.clone();
                Box::pin(async move { Ok(shas) })
            }
        }
        struct ScriptedDeployer {
            output: Mutex<UpgradeRunOutput>,
            calls: Mutex<Vec<String>>,
        }
        impl UpgradeDeployer for ScriptedDeployer {
            fn run_upgrade<'a>(
                &'a self,
                _: &'a Path,
                sha: &'a str,
            ) -> BoxFuture<'a, Result<UpgradeRunOutput>> {
                self.calls.lock().unwrap().push(sha.to_owned());
                let out = self.output.lock().unwrap().clone();
                Box::pin(async move { Ok(out) })
            }
        }

        let runner = DeterministicRunner::new();
        let mut merges = BTreeMap::new();
        let gh_pending = ManualCiGh {
            checks: BTreeMap::new(),
            successful_shas: Vec::new(),
        };
        let deployer = ScriptedDeployer {
            output: Mutex::new(UpgradeRunOutput {
                exit_code: 0,
                output_tail: format!(
                    "already satisfied (--at-least): every host runs {sha3} on main (descendant of {} via git merge-base --is-ancestor)",
                    &sha3[..12]
                ),
            }),
            calls: Mutex::new(Vec::new()),
        };

        // 1. Single task in manual-only repo: past 90m DEPLOY_IMAGE_WAIT, must defer passively
        //    with ONE deduplicated Trail Rule note and zero LLM fallback notes.
        let t_single =
            setup_merged_task("Manual single", "https://github.com/o/r/pull/101", &sha2).await;
        clock.advance(DEPLOY_IMAGE_WAIT + chrono::TimeDelta::minutes(30));
        let out_wait_1 = runner
            .execute_merge_with_deployer(
                &board,
                &t_single,
                &dispatch_id,
                &client,
                &gh_pending,
                &deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_wait_1, MergeOutcome::Deferred { ref reason, .. } if reason.contains("waiting passively")),
            "manual-only repo must defer passively past 90m instead of LLM fallback: {out_wait_1:?}"
        );
        assert!(deployer.calls.lock().unwrap().is_empty());

        clock.advance(chrono::TimeDelta::minutes(60));
        let out_wait_2 = runner
            .execute_merge_with_deployer(
                &board,
                &t_single,
                &dispatch_id,
                &client,
                &gh_pending,
                &deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_wait_2, MergeOutcome::Deferred { .. }),
            "repeat poll at +180m must keep deferring passively: {out_wait_2:?}"
        );
        let d_single = client.task(&t_single).await.unwrap();
        let passive_notes = d_single
            .notes
            .iter()
            .filter(|n| n.text.starts_with(DET_AFTER_MERGE_PASSIVE_WAIT_PREFIX))
            .count();
        assert_eq!(
            passive_notes, 1,
            "passive wait Trail Rule note must be written exactly once per pass"
        );
        assert!(
            !d_single
                .notes
                .iter()
                .any(|n| n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX)),
            "manual-only passive wait must not post LLM fallback finding note"
        );

        // 2. Hours later (+6h), manual batch deploy builds `sha3` and holds the server upgrade
        //    lock while rolling out: lock contention must defer cleanly with ONE lock-wait note
        //    instead of falsely falling back because `now - ready_at > 90m`.
        clock.advance(chrono::TimeDelta::hours(4));
        let gh_c3_green = ManualCiGh {
            checks: BTreeMap::from([(sha3.clone(), Checks::Passed)]),
            successful_shas: vec![sha3.clone()],
        };
        let lock_deployer = ScriptedDeployer {
            output: Mutex::new(UpgradeRunOutput {
                exit_code: 1,
                output_tail: "upgrade: upgrade 20261222T180000Z-1 holds /opt/agent-board/.git/agent-board-upgrade.lock\nupgrade: could not take the upgrade lock on board-host".into(),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_lock = runner
            .execute_merge_with_deployer(
                &board,
                &t_single,
                &dispatch_id,
                &client,
                &gh_c3_green,
                &lock_deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_lock, MergeOutcome::Deferred { ref reason, .. } if reason.contains("upgrade lock is busy")),
            "lock contention after long passive wait must defer cleanly: {out_lock:?}"
        );
        assert_eq!(
            client
                .task(&t_single)
                .await
                .unwrap()
                .notes
                .iter()
                .filter(|n| n.text.starts_with(DET_AFTER_MERGE_LOCK_WAIT_PREFIX))
                .count(),
            1,
            "first lock contention must write one Trail Rule lock-wait note"
        );

        // Once the manual batch deploy finishes, `--at-least` reports already satisfied and
        // closes the task at 0 LLM tokens.
        clock.advance(chrono::TimeDelta::minutes(5));
        let out_closed = runner
            .execute_merge_with_deployer(
                &board,
                &t_single,
                &dispatch_id,
                &client,
                &gh_c3_green,
                &deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_closed, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == &sha3),
            "manual batch deploy green descendant must close passively waiting task: {out_closed:?}"
        );
        assert_eq!(
            client.task(&t_single).await.unwrap().task.status,
            TaskStatus::Done
        );

        // 3. Persistent lock contention past DEPLOY_LOCK_WAIT (30m) STILL falls back to LLM judge.
        let t_stuck_lock =
            setup_merged_task("Stuck lock", "https://github.com/o/r/pull/102", &sha3).await;
        let out_lock_1 = runner
            .execute_merge_with_deployer(
                &board,
                &t_stuck_lock,
                &dispatch_id,
                &client,
                &gh_c3_green,
                &lock_deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(matches!(out_lock_1, MergeOutcome::Deferred { .. }));
        clock.advance(DEPLOY_LOCK_WAIT + chrono::TimeDelta::minutes(5));
        let out_lock_2 = runner
            .execute_merge_with_deployer(
                &board,
                &t_stuck_lock,
                &dispatch_id,
                &client,
                &gh_c3_green,
                &lock_deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_lock_2, MergeOutcome::FallbackToAfterMergeJudge { .. }),
            "persistent lock contention past DEPLOY_LOCK_WAIT must fall back: {out_lock_2:?}"
        );

        // 4. Multi-task deploy train in manual-only repo: past 180m (DEPLOY_IMAGE_WAIT * 2),
        //    must defer passively with ONE passive-wait note per task and zero LLM fallback.
        let t_a =
            setup_merged_task("Train manual A", "https://github.com/o/r/pull/103", &sha1).await;
        let t_b =
            setup_merged_task("Train manual B", "https://github.com/o/r/pull/104", &sha2).await;
        clock.advance(DEPLOY_IMAGE_WAIT * 2 + chrono::TimeDelta::minutes(60));
        let out_train_wait = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[t_a.clone(), t_b.clone()],
                &dispatch_id,
                &client,
                &gh_pending,
                &deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_train_wait, MergeOutcome::Deferred { ref reason, .. } if reason.contains("waiting passively")),
            "manual-only deploy train must defer passively past 180m: {out_train_wait:?}"
        );
        for tid in [&t_a, &t_b] {
            let d = client.task(tid).await.unwrap();
            assert_eq!(
                d.notes
                    .iter()
                    .filter(|n| n.text.starts_with(DET_AFTER_MERGE_PASSIVE_WAIT_PREFIX))
                    .count(),
                1
            );
            assert!(
                !d.notes
                    .iter()
                    .any(|n| n.text.starts_with(DET_AFTER_MERGE_FALLBACK_PREFIX))
            );
        }

        // 5. Partial green train in manual-only repo: if `sha1` already got a green image while
        //    `sha2` is still pending, deploy/close `t_a` immediately and keep `t_b` waiting.
        let gh_c1_green = ManualCiGh {
            checks: BTreeMap::from([(sha1.clone(), Checks::Passed)]),
            successful_shas: vec![sha1.clone()],
        };
        let partial_deployer = ScriptedDeployer {
            output: Mutex::new(UpgradeRunOutput {
                exit_code: 0,
                output_tail: "ok".into(),
            }),
            calls: Mutex::new(Vec::new()),
        };
        let out_partial = runner
            .execute_deploy_train_with_deployer(
                &board,
                &[t_a.clone(), t_b.clone()],
                &dispatch_id,
                &client,
                &gh_c1_green,
                &partial_deployer,
                |_| work.clone(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_partial, MergeOutcome::MergedAndDone { merge_commit: Some(ref c), .. } if c == &sha1),
            "manual-only train must deploy earlier green commit immediately: {out_partial:?}"
        );
        assert_eq!(
            client.task(&t_a).await.unwrap().task.status,
            TaskStatus::Done
        );
        assert_eq!(
            client.task(&t_b).await.unwrap().task.status,
            TaskStatus::Review
        );

        // 6. Automatic `ci.yml` repo (with `schedule:`): past 90m single / 180m train STILL
        //    falls back to LLM AfterMerge judge as before.
        let auto_dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(auto_dir.path().join(".github/workflows")).unwrap();
        std::fs::write(
            auto_dir.path().join(".github/workflows/ci.yml"),
            scheduled_ci,
        )
        .unwrap();
        let t_auto =
            setup_merged_task("Auto CI timeout", "https://github.com/o/r/pull/105", &sha3).await;
        clock.advance(DEPLOY_IMAGE_WAIT + chrono::TimeDelta::minutes(5));
        let out_auto_timeout = runner
            .execute_merge_with_deployer(
                &board,
                &t_auto,
                &dispatch_id,
                &client,
                &gh_pending,
                &deployer,
                |_| auto_dir.path().to_path_buf(),
                &mut merges,
                clock.now(),
            )
            .await
            .unwrap();
        assert!(
            matches!(out_auto_timeout, MergeOutcome::FallbackToAfterMergeJudge { ref reason } if reason.contains("stayed pending past 90m")),
            "automatic-CI repo must still fall back after 90m DEPLOY_IMAGE_WAIT: {out_auto_timeout:?}"
        );

        state.shutdown();
        server_handle.abort();
    }

    #[test]
    fn standing_review_ignores_non_dispatcher_void_and_accepts_dispatcher_void() {
        let pass = note(
            2,
            "antigravity:rev-1",
            NoteKind::Decision,
            "review: pass. Clean diff.\npr: none",
            "2026-11-08T12:00:00Z",
        );
        let parked_before = json!([{
            "seq": 9, "at": "2026-11-08T11:00:00Z", "board": "factory", "actor": "t3:worker",
            "type": "task_updated", "task": "factory-7",
            "payload": {"from": "doing", "to": "review"},
        }]);
        let run = review_run("antigravity:rev-1", RunState::Succeeded);

        for spoof_agent in ["t3:worker", "antigravity:rev-1", "t3:unrelated"] {
            let spoof_void = note(
                3,
                spoof_agent,
                NoteKind::Decision,
                "review: void. Unauthorized.",
                "2026-11-08T12:30:00Z",
            );
            // Without a prior pass: stays Waits (must NOT withdraw).
            let d_no_pass = detail(vec![spoof_void.clone()], parked_before.clone());
            assert_eq!(
                standing_review(&d_no_pass, std::slice::from_ref(&run)),
                StandingReview::Waits,
                "non-dispatcher ({spoof_agent}) review: void without prior pass must stay Waits"
            );

            // With a prior standing pass: pass still stands.
            let d_with_pass = detail(vec![pass.clone(), spoof_void], parked_before.clone());
            assert!(
                matches!(
                    standing_review(&d_with_pass, std::slice::from_ref(&run)),
                    StandingReview::Passed(n) if n.id == 2
                ),
                "non-dispatcher ({spoof_agent}) review: void must not withdraw standing pass"
            );
        }

        // Dispatcher's review: void withdraws the pass.
        for dispatch_agent in ["dispatch:mac-air", "dispatch:mac-pro"] {
            let disp_void = note(
                4,
                dispatch_agent,
                NoteKind::Decision,
                "decision: review: void. Conflict.",
                "2026-11-08T12:45:00Z",
            );
            let d_void = detail(vec![pass.clone(), disp_void], parked_before.clone());
            assert_eq!(
                standing_review(&d_void, std::slice::from_ref(&run)),
                StandingReview::Withdrawn,
                "dispatcher ({dispatch_agent}) review: void must withdraw"
            );
        }
    }

    #[tokio::test]
    async fn execute_merge_reopens_only_on_dispatcher_void_not_other_agents() {
        use board_proto::{
            AddNote, AgentRole, CreateBoard, CreateRun, CreateTask, DeviceName, Priority,
            RegisterAgent, Runtime, UpdateRun, UpdateTask,
        };
        use board_server::{AppState, Db, ManualClock, ServerConfig};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        struct PendingPrGh;

        impl Gh for PendingPrGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                pr: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::PullRequest>> {
                let url = pr.to_owned();
                Box::pin(async move {
                    Ok(crate::gh::PullRequest {
                        url,
                        state: crate::gh::PrState::Open,
                        draft: false,
                        base_ref: "main".to_owned(),
                        head_ref: "feat/void-test".to_owned(),
                        head_oid: "2222222222222222222222222222222222222222".to_owned(),
                        cross_repository: false,
                        merge_commit: None,
                        merge_state: crate::gh::MergeState::Clean,
                        draft_mergeable: false,
                        review_decision: crate::gh::ReviewDecision::Approved,
                        checks: Checks::Pending,
                        passed_checks: Vec::new(),
                        billing_refused_checks: Vec::new(),
                    })
                })
            }

            fn ready<'a>(&'a self, _project: &'a Path, _pr: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
                Box::pin(async { Ok(crate::gh::Updated::Done) })
            }

            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _pr: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
                Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
            }

            fn commit_check_status<'a>(
                &'a self,
                _project: &'a Path,
                _pr_url: Option<&'a str>,
                _sha: &'a str,
                _check_name: &'a str,
            ) -> BoxFuture<'a, Result<Checks>> {
                Box::pin(async { Ok(Checks::Pending) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-11-25T12:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock.clone());
        let dev: DeviceName = "mac-air".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base_url = format!("http://{addr}");
        let client_as =
            |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
        let worker_id: AgentId = "t3:worker-1".parse().unwrap();
        let review_id: AgentId = "antigravity:rev-1".parse().unwrap();
        let outsider_id: AgentId = "t3:outsider-1".parse().unwrap();
        let dispatch_id: AgentId = "dispatch:mac-air".parse().unwrap();
        let dispatch_client = client_as(Some(dispatch_id.clone()));
        let worker_client = client_as(Some(worker_id.clone()));
        let review_client = client_as(Some(review_id.clone()));
        let outsider_client = client_as(Some(outsider_id.clone()));

        for (c, id, role) in [
            (&worker_client, &worker_id, AgentRole::Worker),
            (&review_client, &review_id, AgentRole::Worker),
            (&outsider_client, &outsider_id, AgentRole::Worker),
            (&dispatch_client, &dispatch_id, AgentRole::Coordinator),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some("github.com/o/r".into()),
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,

                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = dispatch_client
            .create_board(&CreateBoard {
                slug: "factory".parse().unwrap(),
                title: "Factory".into(),
                goal: "Ship".into(),
                autopilot: true,
                temporary: false,
                repos: vec!["github.com/o/r".into()],
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();

        let create_in_review = |title: &str| {
            let worker_client = worker_client.clone();
            let worker_id = worker_id.clone();
            let title = title.to_owned();
            async move {
                let created = worker_client
                    .create_task(&CreateTask {
                        board: "factory".parse().unwrap(),
                        title,
                        body: "Ship change".into(),
                        acceptance: "cargo test".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: worker_id.clone(),
                        repo: Some("github.com/o/r".into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                let _ = worker_client
                    .update_task(
                        &created.id,
                        &UpdateTask {
                            agent: Some(worker_id.clone().into()),
                            version: created.version,
                            status: Some(TaskStatus::Review),
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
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
                    .unwrap();
                created.id
            }
        };

        let runner = DeterministicRunner::new();
        let mut merges = BTreeMap::new();
        let project_for = |_: &Task| dir.path().to_path_buf();

        // 1. Task in review with NO prior pass: owner, judge, and unrelated agent each post
        //    `review: void` -> runner MUST NOT withdraw/reopen it (stays Review).
        let unpassed = create_in_review("Unpassed review task").await;
        for (c, id) in [
            (&worker_client, &worker_id),
            (&review_client, &review_id),
            (&outsider_client, &outsider_id),
        ] {
            c.add_note(
                &unpassed,
                &AddNote {
                    agent: id.clone(),
                    kind: NoteKind::Decision,
                    text: format!("review: void. Spoofed by {id}."),
                },
            )
            .await
            .unwrap();
        }
        let out_unpassed = runner
            .execute_merge(
                &board,
                &unpassed,
                &dispatch_id,
                &dispatch_client,
                &PendingPrGh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_unpassed, MergeOutcome::Noop { .. }),
            "non-dispatcher review: void on unpassed task must Noop, got {out_unpassed:?}"
        );
        assert_eq!(
            dispatch_client.task(&unpassed).await.unwrap().task.status,
            TaskStatus::Review,
            "non-dispatcher review: void must not reopen task"
        );

        // 2. Task in review WITH a standing pass: non-dispatcher review: void notes from owner,
        //    judge, and unrelated agent must NOT withdraw or reopen it; checks remain Deferred.
        let passed = create_in_review("Passed review task").await;
        let rev_run = dispatch_client
            .create_run(&CreateRun {
                task_id: Some(passed.clone()),
                board: Some("factory".parse().unwrap()),
                kind: RunKind::Review,
                origin: RunOrigin::Managed,
                device: dev.clone(),
                runner: "acp".into(),
                agent_id: Some(review_id.clone()),
                state: Some(RunState::Running),
                lease_ttl_secs: Some(300),
                lease_expires_at: None,
                worktree_branch: None,
                cwd: None,
                title: Some("review".into()),
                attach_hint: None,
                cost_units: 2,
                policy_version: None,
                conflict_keys: vec![],
            })
            .await
            .unwrap();
        review_client
            .add_note(
                &passed,
                &AddNote {
                    agent: review_id.clone(),
                    kind: NoteKind::Decision,
                    text: "review: pass. LGTM.\npr: https://github.com/o/r/pull/42".into(),
                },
            )
            .await
            .unwrap();
        dispatch_client
            .update_run(
                &rev_run.id,
                &UpdateRun {
                    state: Some(RunState::Succeeded),
                    outcome: Some(Some(json!({"status": "review_pass"}))),
                    ..UpdateRun::default()
                },
            )
            .await
            .unwrap();

        for (c, id) in [
            (&worker_client, &worker_id),
            (&review_client, &review_id),
            (&outsider_client, &outsider_id),
        ] {
            c.add_note(
                &passed,
                &AddNote {
                    agent: id.clone(),
                    kind: NoteKind::Decision,
                    text: format!("review: void. Spoofed by {id}."),
                },
            )
            .await
            .unwrap();
        }
        let out_passed = runner
            .execute_merge(
                &board,
                &passed,
                &dispatch_id,
                &dispatch_client,
                &PendingPrGh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_passed, MergeOutcome::Deferred { .. }),
            "standing pass must survive non-dispatcher review: void and defer on pending checks, got {out_passed:?}"
        );
        assert_eq!(
            dispatch_client.task(&passed).await.unwrap().task.status,
            TaskStatus::Review
        );

        // 3. Dispatcher's own `review: void` DOES withdraw the pass and set the task `open`.
        dispatch_client
            .add_note(
                &passed,
                &AddNote {
                    agent: dispatch_id.clone(),
                    kind: NoteKind::Decision,
                    text: "decision: review: void. Reopened by dispatcher.".into(),
                },
            )
            .await
            .unwrap();
        let out_reopened = runner
            .execute_merge(
                &board,
                &passed,
                &dispatch_id,
                &dispatch_client,
                &PendingPrGh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_reopened, MergeOutcome::Reopened { .. }),
            "dispatcher review: void must reopen task, got {out_reopened:?}"
        );
        assert_eq!(
            dispatch_client.task(&passed).await.unwrap().task.status,
            TaskStatus::Open,
            "dispatcher review: void must set task open"
        );

        // 4. Dispatcher in-place `decision: review: void (re-review).` yields
        //    `StandingReview::Waits` (NOT `Withdrawn`) so `execute_merge` returns `Noop`
        //    and keeps the task in `Review` instead of releasing it to `Open`, while
        //    non-dispatcher spoofed `review: void (re-review)` is ignored.
        let rereview_task = create_in_review("In-place re-review void task").await;
        let rev_run2 = dispatch_client
            .create_run(&CreateRun {
                task_id: Some(rereview_task.clone()),
                board: Some(board.slug.clone()),
                kind: RunKind::Review,
                origin: RunOrigin::Managed,
                device: dev.clone(),
                runner: "acp".into(),
                agent_id: Some(review_id.clone()),
                state: Some(RunState::Running),
                lease_ttl_secs: Some(180),
                lease_expires_at: None,
                worktree_branch: None,
                cwd: None,
                title: None,
                attach_hint: None,
                cost_units: 2,
                policy_version: None,
                conflict_keys: Vec::new(),
            })
            .await
            .unwrap();
        review_client
            .add_note(
                &rereview_task,
                &AddNote {
                    agent: review_id.clone(),
                    kind: NoteKind::Decision,
                    text: "review: pass. LGTM\npr: https://github.com/o/r/pull/99".into(),
                },
            )
            .await
            .unwrap();
        worker_client
            .add_note(
                &rereview_task,
                &AddNote {
                    agent: worker_id.clone(),
                    kind: NoteKind::Decision,
                    text: "decision: review: void (re-review). Spoofed.".into(),
                },
            )
            .await
            .unwrap();
        let after_spoof = dispatch_client.task(&rereview_task).await.unwrap();
        assert!(
            matches!(
                standing_review(&after_spoof, std::slice::from_ref(&rev_run2)),
                StandingReview::Passed(_)
            ),
            "spoofed non-dispatcher re-review void must not withdraw standing pass"
        );
        dispatch_client
            .add_note(
                &rereview_task,
                &AddNote {
                    agent: dispatch_id.clone(),
                    kind: NoteKind::Decision,
                    text: "decision: review: void (re-review). Shared PR advanced.".into(),
                },
            )
            .await
            .unwrap();
        let after_void = dispatch_client.task(&rereview_task).await.unwrap();
        assert_eq!(
            standing_review(&after_void, &[rev_run2]),
            StandingReview::Waits,
            "dispatcher in-place re-review void must yield StandingReview::Waits"
        );
        let out_rereview = runner
            .execute_merge(
                &board,
                &rereview_task,
                &dispatch_id,
                &dispatch_client,
                &PendingPrGh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert!(
            matches!(out_rereview, MergeOutcome::Noop { .. }),
            "execute_merge after in-place re-review void must Noop without reopening: {out_rereview:?}"
        );
        assert_eq!(
            dispatch_client
                .task(&rereview_task)
                .await
                .unwrap()
                .task
                .status,
            TaskStatus::Review,
            "in-place re-review void must keep task in Review"
        );

        state.shutdown();
        server_handle.abort();
    }

    #[test]
    fn merge_outcome_emits_pr_head_sha_and_preserves_prev_head_across_polls() {
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-28T05:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let t1 = t0 + chrono::TimeDelta::seconds(60);
        let t2 = t1 + chrono::TimeDelta::seconds(60);
        let t3 = t2 + chrono::TimeDelta::seconds(60);

        let merged_json = MergeOutcome::MergedAndDone {
            pr_url: Some("https://github.com/o/r/pull/7".to_owned()),
            pr_head_sha: Some("aaaa111122223333444455556666777788889999".to_owned()),
            merge_commit: Some("bbbb111122223333444455556666777788889999".to_owned()),
            skipped_hosts: Vec::new(),
            catch_up_command: None,
        }
        .to_outcome_json();
        assert_eq!(
            merged_json["pr_head_sha"],
            json!("aaaa111122223333444455556666777788889999")
        );

        let awaiting_json = MergeOutcome::AwaitingAfterMerge {
            pr_url: Some("https://github.com/o/r/pull/8".to_owned()),
            pr_head_sha: Some("cccc111122223333444455556666777788889999".to_owned()),
            merge_commit: Some("dddd111122223333444455556666777788889999".to_owned()),
        }
        .to_outcome_json();
        assert_eq!(
            awaiting_json["pr_head_sha"],
            json!("cccc111122223333444455556666777788889999")
        );

        let pr_none_json = MergeOutcome::MergedAndDone {
            pr_url: None,
            pr_head_sha: None,
            merge_commit: None,
            skipped_hosts: Vec::new(),
            catch_up_command: None,
        }
        .to_outcome_json();
        assert!(
            pr_none_json.get("pr_head_sha").is_none(),
            "pr: none outcome must omit pr_head_sha: {pr_none_json}"
        );

        // Coalesced PR poll sequence: H1 -> H2 -> H2 -> MergedAndDone(H2) keeps prev_pr_head_sha=H1.
        let p0 = MergeOutcome::Deferred {
            reason: "updated PR branch from base; waiting for checks".to_owned(),
            pr_head_sha: Some("111111111111".to_owned()),
        }
        .to_outcome_json_with_poll(None, t0);
        let p1 = MergeOutcome::Deferred {
            reason: "checks still pending".to_owned(),
            pr_head_sha: Some("222222222222".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&p0), t1);
        let p2 = MergeOutcome::Deferred {
            reason: "checks still pending".to_owned(),
            pr_head_sha: Some("222222222222".to_owned()),
        }
        .to_outcome_json_with_poll(Some(&p1), t2);
        assert_eq!(p2["prev_pr_head_sha"], json!("111111111111"));
        let done = MergeOutcome::MergedAndDone {
            pr_url: Some("https://github.com/o/r/pull/9".to_owned()),
            pr_head_sha: Some("222222222222".to_owned()),
            merge_commit: Some("333333333333".to_owned()),
            skipped_hosts: Vec::new(),
            catch_up_command: None,
        }
        .to_outcome_json_with_poll(Some(&p2), t3);
        assert_eq!(done["pr_head_sha"], json!("222222222222"));
        assert_eq!(done["prev_pr_head_sha"], json!("111111111111"));

        // After-merge main CI wait must NOT carry the main merge commit into prev_pr_head_sha.
        let am_wait = MergeOutcome::Deferred {
            reason: image_wait_deferred_reason(MainCiTriggerMode::Automatic, "999999999999", false),
            pr_head_sha: Some("999999999999".to_owned()),
        }
        .to_outcome_json_with_poll(None, t0);
        let am_done = MergeOutcome::MergedAndDone {
            pr_url: Some("https://github.com/o/r/pull/10".to_owned()),
            pr_head_sha: Some("222222222222".to_owned()),
            merge_commit: Some("999999999999".to_owned()),
            skipped_hosts: Vec::new(),
            catch_up_command: None,
        }
        .to_outcome_json_with_poll(Some(&am_wait), t1);
        assert_eq!(am_done["pr_head_sha"], json!("222222222222"));
        assert!(
            am_done.get("prev_pr_head_sha").is_none(),
            "after-merge deploy deferral must not copy main commit into prev_pr_head_sha: {am_done}"
        );
    }

    #[tokio::test]
    async fn execute_merge_records_pr_head_sha_for_pr_merges_and_omits_for_pr_none() {
        use board_proto::{
            AddNote, AgentRole, AgentStateUpdate, CreateBoard, CreateRun, CreateTask, DeviceName,
            Priority, RegisterAgent, Runtime, UpdateRun, UpdateTask,
        };
        use board_server::{AppState, Db, ManualClock, ServerConfig};
        use std::sync::Arc;

        struct MergedPrGh {
            head_oid: String,
            merge_commit: String,
        }
        impl Gh for MergedPrGh {
            fn view<'a>(
                &'a self,
                _project: &'a Path,
                url: &'a str,
            ) -> BoxFuture<'a, Result<PullRequest>> {
                let url = url.to_owned();
                let head_oid = self.head_oid.clone();
                let merge_commit = self.merge_commit.clone();
                Box::pin(async move {
                    Ok(PullRequest {
                        url,
                        state: PrState::Merged,
                        draft: false,
                        base_ref: "main".into(),
                        head_ref: "task/test".into(),
                        head_oid,
                        cross_repository: false,
                        merge_commit: Some(merge_commit),
                        merge_state: crate::gh::MergeState::Clean,
                        draft_mergeable: false,
                        review_decision: crate::gh::ReviewDecision::None,
                        checks: Checks::Passed,
                        passed_checks: vec!["rust".into()],
                        billing_refused_checks: Vec::new(),
                    })
                })
            }
            fn ready<'a>(&'a self, _project: &'a Path, _url: &'a str) -> BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn update_branch<'a>(
                &'a self,
                _project: &'a Path,
                _url: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::Updated>> {
                Box::pin(async { Ok(crate::gh::Updated::Done) })
            }
            fn merge<'a>(
                &'a self,
                _project: &'a Path,
                _url: &'a str,
                _head: &'a str,
            ) -> BoxFuture<'a, Result<crate::gh::MergeSubmit>> {
                Box::pin(async { Ok(crate::gh::MergeSubmit::Submitted) })
            }
            fn commit_check_status<'a>(
                &'a self,
                _project: &'a Path,
                _pr_url: Option<&'a str>,
                _sha: &'a str,
                _check_name: &'a str,
            ) -> BoxFuture<'a, Result<Checks>> {
                Box::pin(async { Ok(Checks::Passed) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-12-28T05:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock);
        let dev: DeviceName = "mac-pro".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base_url = format!("http://{addr}");
        let client_as =
            |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
        let dispatch_id: AgentId = "dispatch:mac-pro".parse().unwrap();
        let worker_id: AgentId = "t3:worker-1".parse().unwrap();
        let review_id: AgentId = "antigravity:review-1".parse().unwrap();
        let dispatch_client = client_as(Some(dispatch_id.clone()));
        let worker_client = client_as(Some(worker_id.clone()));
        let review_client = client_as(Some(review_id.clone()));

        for (c, id, role) in [
            (&dispatch_client, &dispatch_id, AgentRole::Coordinator),
            (&worker_client, &worker_id, AgentRole::Worker),
            (&review_client, &review_id, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some("github.com/o/r".into()),
                branch: None,
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,
                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = dispatch_client
            .create_board(&CreateBoard {
                slug: "prhead".parse().unwrap(),
                title: "PR head SHA test".into(),
                goal: "Ship".into(),
                autopilot: true,
                temporary: false,
                repos: vec!["github.com/o/r".into()],
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();
        worker_client
            .set_state(
                &worker_id,
                &AgentStateUpdate {
                    state: AgentState::Idle,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();

        let create_passed = |title: &'static str, note_text: String| {
            let dispatch_client = dispatch_client.clone();
            let worker_client = worker_client.clone();
            let review_client = review_client.clone();
            let board_slug = board.slug.clone();
            let dev = dev.clone();
            let worker_id = worker_id.clone();
            let review_id = review_id.clone();
            async move {
                let task = worker_client
                    .create_task(&CreateTask {
                        board: board_slug.clone(),
                        title: title.into(),
                        body: "Ship change".into(),
                        acceptance: "cargo test".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: worker_id.clone(),
                        repo: Some("github.com/o/r".into()),
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        origin: None,
                        size: None,
                        before: None,
                        after: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                let _ = worker_client
                    .update_task(
                        &task.id,
                        &UpdateTask {
                            agent: Some(worker_id.into()),
                            version: task.version,
                            status: Some(TaskStatus::Review),
                            title: None,
                            body: None,
                            acceptance: None,
                            priority: None,
                            blockers: None,
                            blocked_reason: None,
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
                    .unwrap();
                let rev_run = dispatch_client
                    .create_run(&CreateRun {
                        task_id: Some(task.id.clone()),
                        board: Some(board_slug),
                        kind: RunKind::Review,
                        origin: RunOrigin::Managed,
                        device: dev,
                        runner: "acp".into(),
                        agent_id: Some(review_id.clone()),
                        state: Some(RunState::Running),
                        lease_ttl_secs: Some(180),
                        lease_expires_at: None,
                        worktree_branch: None,
                        cwd: None,
                        title: None,
                        attach_hint: None,
                        cost_units: 2,
                        policy_version: None,
                        conflict_keys: Vec::new(),
                    })
                    .await
                    .unwrap();
                review_client
                    .add_note(
                        &task.id,
                        &AddNote {
                            agent: review_id,
                            kind: NoteKind::Decision,
                            text: note_text,
                        },
                    )
                    .await
                    .unwrap();
                dispatch_client
                    .update_run(
                        &rev_run.id,
                        &UpdateRun {
                            state: Some(RunState::Succeeded),
                            ..UpdateRun::default()
                        },
                    )
                    .await
                    .unwrap();
                task.id
            }
        };

        let head_sha = "1234567890abcdef1234567890abcdef12345678";
        let merge_sha = "abcdef1234567890abcdef1234567890abcdef12";
        let gh = MergedPrGh {
            head_oid: head_sha.to_owned(),
            merge_commit: merge_sha.to_owned(),
        };
        let runner = DeterministicRunner::new();
        let mut merges = BTreeMap::new();
        let project_for = |_: &Task| dir.path().to_path_buf();

        // 1. PR-backed MergedAndDone includes pr_head_sha.
        let t_done = create_passed(
            "PR merged and done",
            format!(
                "review: pass. LGTM.\ncheck: cargo test => 0\nhead: {head_sha}\npr: https://github.com/o/r/pull/701"
            ),
        )
        .await;
        let out_done = runner
            .execute_merge(
                &board,
                &t_done,
                &dispatch_id,
                &dispatch_client,
                &gh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert_eq!(
            out_done,
            MergeOutcome::MergedAndDone {
                pr_url: Some("https://github.com/o/r/pull/701".to_owned()),
                pr_head_sha: Some(head_sha.to_owned()),
                merge_commit: Some(merge_sha.to_owned()),
                skipped_hosts: Vec::new(),
                catch_up_command: None,
            }
        );
        assert_eq!(out_done.to_outcome_json()["pr_head_sha"], json!(head_sha));

        // 2. PR-backed AwaitingAfterMerge includes pr_head_sha.
        let t_am = create_passed(
            "PR awaiting after merge",
            format!(
                "review: pass. LGTM.\ncheck: cargo test => 0\nhead: {head_sha}\nafter merge: deploy/upgrade.sh --yes\npr: https://github.com/o/r/pull/702"
            ),
        )
        .await;
        let out_am = runner
            .execute_merge(
                &board,
                &t_am,
                &dispatch_id,
                &dispatch_client,
                &gh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert_eq!(
            out_am,
            MergeOutcome::AwaitingAfterMerge {
                pr_url: Some("https://github.com/o/r/pull/702".to_owned()),
                pr_head_sha: Some(head_sha.to_owned()),
                merge_commit: Some(merge_sha.to_owned()),
            }
        );
        assert_eq!(out_am.to_outcome_json()["pr_head_sha"], json!(head_sha));

        // 3. `pr: none` MergedAndDone omits pr_head_sha.
        let t_none = create_passed(
            "No-PR merge",
            "review: pass. Verified locally.\ncheck: cargo test => 0\npr: none".to_owned(),
        )
        .await;
        let out_none = runner
            .execute_merge(
                &board,
                &t_none,
                &dispatch_id,
                &dispatch_client,
                &gh,
                project_for,
                &mut merges,
                now,
            )
            .await
            .unwrap();
        assert_eq!(
            out_none,
            MergeOutcome::MergedAndDone {
                pr_url: None,
                pr_head_sha: None,
                merge_commit: None,
                skipped_hosts: Vec::new(),
                catch_up_command: None,
            }
        );
        assert!(out_none.to_outcome_json().get("pr_head_sha").is_none());

        state.shutdown();
        server_handle.abort();
    }

    #[tokio::test]
    async fn execute_housekeeping_release_away_owner_reopens_without_ask_and_blocks_with_open_ask()
    {
        use board_proto::{
            AgentRole, AgentState, AgentStateUpdate, CreateAsk, CreateBoard, CreateTask,
            DeviceName, Priority, RegisterAgent, Runtime,
        };
        use board_server::{AppState, Db, ManualClock, ServerConfig};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("board.db");
        let db = Db::open(&db_path).unwrap();
        let now: Timestamp = "2026-12-30T09:00:00Z".parse().unwrap();
        let clock = Arc::new(ManualClock::new(now));
        let state = AppState::new(db, &ServerConfig::new(db_path), clock);
        let dev: DeviceName = "mac-pro".parse().unwrap();
        let token = state.create_device(&dev, true).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(srv_state)).await;
        });

        let base_url = format!("http://{addr}");
        let client_as =
            |agent: Option<AgentId>| Client::new(&base_url, token.clone(), agent, None).unwrap();
        let dispatch_id: AgentId = "dispatch:mac-pro".parse().unwrap();
        let worker_a: AgentId = "antigravity:run-a".parse().unwrap();
        let worker_b: AgentId = "antigravity:run-b".parse().unwrap();
        let dispatch_client = client_as(Some(dispatch_id.clone()));
        let client_a = client_as(Some(worker_a.clone()));
        let client_b = client_as(Some(worker_b.clone()));

        for (c, id, role) in [
            (&dispatch_client, &dispatch_id, AgentRole::Coordinator),
            (&client_a, &worker_a, AgentRole::Worker),
            (&client_b, &worker_b, AgentRole::Worker),
        ] {
            c.register(&RegisterAgent {
                id: id.clone(),
                runtime: Runtime::Antigravity,
                device: dev.clone(),
                role,
                title: None,
                repo: Some("github.com/o/r".into()),
                branch: Some("task/demo".into()),
                cwd: None,
                native_ids: BTreeMap::new(),
                forked_from: None,
                parent_agent: None,
                wakeable: None,
            })
            .await
            .unwrap();
        }
        let board = dispatch_client
            .create_board(&CreateBoard {
                slug: "hkrel".parse().unwrap(),
                title: "Housekeeping release test".into(),
                goal: "Ship".into(),
                autopilot: true,
                temporary: false,
                repos: vec!["github.com/o/r".into()],
                home_devices: vec![dev.clone()],
            })
            .await
            .unwrap();

        let make_doing = |c: Client, owner_id: AgentId, title: &'static str| {
            let board_slug = board.slug.clone();
            async move {
                let task = c
                    .create_task(&CreateTask {
                        board: board_slug,
                        title: title.into(),
                        body: "Work".into(),
                        acceptance: "Pass".into(),
                        priority: Priority::P2,
                        parent: None,
                        blockers: vec![],
                        auto: Some(true),
                        not_before: None,
                        rank: None,
                        rank_top: false,
                        claim: true,
                        agent: owner_id,
                        size: None,
                        repo: None,
                        weight: None,
                        resource_units: None,
                        requires: vec![],
                        tolerations: vec![],
                        conflict_keys: vec![],
                        affinity: None,
                        preferred_runner: None,
                        before: None,
                        after: None,
                        origin: None,
                        expedited: None,
                        wait_for_device: None,
                        proposal: None,
                    })
                    .await
                    .unwrap();
                task.id
            }
        };

        // 1. No open ask -> Trail Rule note + released to `open`.
        let t_open = make_doing(client_a.clone(), worker_a.clone(), "Preempted without ask").await;
        client_a
            .set_state(
                &worker_a,
                &AgentStateUpdate {
                    state: AgentState::Ended,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();
        let runner = DeterministicRunner::new();
        let workers = BTreeMap::new();
        let out_open = runner
            .execute_housekeeping(
                &HousekeepingAction::ReleaseAwayOwner {
                    task_id: t_open.clone(),
                    owner: worker_a.clone(),
                    away_since: Some(now),
                },
                &dispatch_id,
                &dispatch_client,
                &workers,
            )
            .await
            .unwrap();
        assert_eq!(
            out_open,
            HousekeepingOutcome::Opened {
                task_id: t_open.clone(),
                action: "release_away_owner",
            }
        );
        let detail_open = dispatch_client.task(&t_open).await.unwrap();
        assert_eq!(detail_open.task.status, TaskStatus::Open);
        assert!(detail_open.task.owner.is_none());
        assert!(
            detail_open
                .notes
                .iter()
                .any(|n| n.text.contains("set it open for a new worker")),
            "expected Trail Rule note on reopened task: {:?}",
            detail_open.notes
        );

        // 2. Open ask present -> Trail Rule note + parked `blocked` (never released to `open`).
        let t_ask = make_doing(
            client_b.clone(),
            worker_b.clone(),
            "Preempted with open ask",
        )
        .await;
        let ask = client_b
            .create_ask(&CreateAsk {
                agent: worker_b.clone(),
                board: board.slug.clone(),
                task: Some(t_ask.clone()),
                kind: board_proto::AskKind::Decision,
                question: "Pick A or B? Reason: design".into(),
                options: vec!["A".into(), "B".into()],
                change: None,
                task_change: None,
            })
            .await
            .unwrap();
        client_b
            .set_state(
                &worker_b,
                &AgentStateUpdate {
                    state: AgentState::Ended,
                    paused_until: None,
                    said: None,
                    token_usage: None,
                    stop: None,
                },
            )
            .await
            .unwrap();
        let out_blocked = runner
            .execute_housekeeping(
                &HousekeepingAction::ReleaseAwayOwner {
                    task_id: t_ask.clone(),
                    owner: worker_b.clone(),
                    away_since: Some(now),
                },
                &dispatch_id,
                &dispatch_client,
                &workers,
            )
            .await
            .unwrap();
        assert_eq!(
            out_blocked,
            HousekeepingOutcome::Blocked {
                task_id: t_ask.clone(),
                action: "release_away_owner",
            }
        );
        assert_eq!(out_blocked.to_outcome_json()["status"], json!("blocked"));
        let detail_blocked = dispatch_client.task(&t_ask).await.unwrap();
        assert_eq!(detail_blocked.task.status, TaskStatus::Blocked);
        assert!(
            detail_blocked.task.owner.is_none(),
            "parking blocked on open ask must clear away owner so AnswerGoneAsker can reopen regardless of asker: {:?}",
            detail_blocked.task.owner
        );
        assert!(
            detail_blocked
                .task
                .blocked_reason
                .as_deref()
                .is_some_and(|r| r.contains(&format!("ask #{}:", ask.ask.id))),
            "expected blocked_reason citing `ask #{}:` marker: {:?}",
            ask.ask.id,
            detail_blocked.task.blocked_reason
        );
        assert!(
            detail_blocked
                .notes
                .iter()
                .any(|n| n.text.contains(&format!("ask #{}", ask.ask.id))
                    && n.text.contains("parked this task as blocked")),
            "expected Trail Rule note citing ask #{}: {:?}",
            ask.ask.id,
            detail_blocked.notes
        );

        state.shutdown();
        server_handle.abort();
    }
}
