//! Live run-event flushing, transcript archival, token backfill, and telemetry outbox.

use super::*;

pub(super) fn valid_transcript_uri(uri: &str) -> bool {
    let trimmed = uri.trim();
    !trimmed.is_empty()
        && trimmed == uri
        && trimmed.chars().count() <= TRANSCRIPT_URI_MAX_CHARS
        && !trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
}

pub(super) fn archive_retry_delay(attempts: u32) -> TimeDelta {
    let shift = attempts.min(8);
    let secs = (ARCHIVE_RETRY_FIRST_SECS.saturating_mul(1i64 << shift)).min(ARCHIVE_RETRY_MAX_SECS);
    TimeDelta::seconds(secs)
}

pub(super) fn compute_file_sha256(path: &Path) -> Result<String> {
    use std::io::Read as _;
    let mut file =
        std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65_536];
    loop {
        let n = file
            .read(&mut buf)
            .with_context(|| format!("reading {}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(crate::config::hex(&hasher.finalize()))
}

/// Grace window between `SIGTERM` and `SIGKILL` when tearing down a timed-out archive
/// command's Unix process group.
#[cfg(unix)]
const ARCHIVE_SIGTERM_GRACE: Duration = Duration::from_millis(500);
/// Maximum wait after `SIGKILL` for the archive process group to leave the OS process table.
#[cfg(unix)]
const ARCHIVE_SIGKILL_WAIT: Duration = Duration::from_millis(500);

#[cfg(unix)]
fn signal_archive_process_group(pgid: u32, signal: rustix::process::Signal) -> bool {
    let Some(raw) = i32::try_from(pgid).ok().filter(|&p| p > 0) else {
        return false;
    };
    let Some(pid) = rustix::process::Pid::from_raw(raw) else {
        return false;
    };
    rustix::process::kill_process_group(pid, signal).is_ok()
}

/// Drops any remaining Unix process group for an in-flight archive command if its future is
/// cancelled or unwound before explicit teardown completes.
struct ArchiveProcessGroupGuard {
    pgid: Option<u32>,
}

impl ArchiveProcessGroupGuard {
    fn new(pgid: Option<u32>) -> Self {
        Self { pgid }
    }

    fn disarm(&mut self) {
        self.pgid = None;
    }
}

impl Drop for ArchiveProcessGroupGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid.take() {
            let _ = signal_archive_process_group(pgid, rustix::process::Signal::KILL);
        }
        #[cfg(not(unix))]
        let _ = self.pgid.take();
    }
}

async fn teardown_archive_process_group(child: &mut tokio::process::Child, pgid: Option<u32>) {
    let mut child_reaped = child.try_wait().ok().flatten().is_some();

    #[cfg(unix)]
    {
        if child_reaped && !pgid.is_some_and(crate::process_identity::raw_process_group_exists) {
            return;
        }
        // 1. Send SIGTERM to the entire process group so children (`storagectl`/`rclone`) can
        // clean up temporary state before exiting.
        if let Some(pg) = pgid {
            let _ = signal_archive_process_group(pg, rustix::process::Signal::TERM);
        }
        let term_deadline = tokio::time::Instant::now() + ARCHIVE_SIGTERM_GRACE;
        if !child_reaped {
            let rem = term_deadline.saturating_duration_since(tokio::time::Instant::now());
            if let Ok(Ok(_)) = tokio::time::timeout(rem, child.wait()).await {
                child_reaped = true;
            }
        }
        if child_reaped {
            while pgid.is_some_and(crate::process_identity::raw_process_group_exists)
                && tokio::time::Instant::now() < term_deadline
            {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            if !pgid.is_some_and(crate::process_identity::raw_process_group_exists) {
                return;
            }
        }
        // 2. Escalate to SIGKILL across the entire process group and reap the direct child.
        if let Some(pg) = pgid {
            let _ = signal_archive_process_group(pg, rustix::process::Signal::KILL);
        }
        if !child_reaped {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        let kill_deadline = tokio::time::Instant::now() + ARCHIVE_SIGKILL_WAIT;
        while pgid.is_some_and(crate::process_identity::raw_process_group_exists)
            && tokio::time::Instant::now() < kill_deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[cfg(not(unix))]
    {
        let _ = pgid;
        if !child_reaped {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

pub(super) async fn run_archive_command(
    cfg: &ArchiveConfig,
    job: &TranscriptArchiveJob,
) -> Result<String> {
    run_archive_command_with_timeout(cfg, job, cfg.timeout()).await
}

pub(super) async fn run_archive_command_with_timeout(
    cfg: &ArchiveConfig,
    job: &TranscriptArchiveJob,
    timeout: Duration,
) -> Result<String> {
    use tokio::io::AsyncReadExt as _;

    let board_seg = job
        .board
        .as_ref()
        .map(BoardSlug::as_str)
        .unwrap_or("unassigned");
    let default_uri = cfg.uri_prefix.as_deref().map(|prefix| {
        let trimmed = prefix.trim_end_matches('/');
        format!("{trimmed}/{board_seg}/{}.jsonl", job.run_id)
    });
    let Some(template) = cfg.command.as_ref().filter(|c| !c.is_empty()) else {
        anyhow::bail!(
            "[archive] enabled = true requires a non-empty `command` template in config.toml"
        );
    };
    let file_str = job.file.to_string_lossy();
    let uri_placeholder = default_uri.as_deref().unwrap_or("");
    let substitute = |part: &str| -> String {
        part.replace("{file}", &file_str)
            .replace("{run_id}", job.run_id.as_str())
            .replace("{board}", board_seg)
            .replace("{uri}", uri_placeholder)
    };
    let program = substitute(&template[0]);
    let args: Vec<String> = template[1..].iter().map(|a| substitute(a)).collect();

    let mut cmd = tokio::process::Command::new(&program);
    cmd.args(&args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawning archive command {program:?}"))?;
    let pgid = child.id();
    // Declared after `child` so cancellation/unwind drops `pg_guard` before `child` is reaped,
    // killing the entire process group while `pgid` is still guaranteed to belong to this child.
    let mut pg_guard = ArchiveProcessGroupGuard::new(pgid);
    let mut stdout_pipe = child
        .stdout
        .take()
        .context("archive command stdout not piped")?;
    let mut stderr_pipe = child
        .stderr
        .take()
        .context("archive command stderr not piped")?;

    let wait_io = async {
        let mut stdout_buf = Vec::new();
        let mut stderr_buf = Vec::new();
        let (stdout_res, stderr_res) = tokio::join!(
            stdout_pipe.read_to_end(&mut stdout_buf),
            stderr_pipe.read_to_end(&mut stderr_buf),
        );
        stdout_res.with_context(|| format!("reading archive command {program:?} stdout"))?;
        stderr_res.with_context(|| format!("reading archive command {program:?} stderr"))?;
        let status = child
            .wait()
            .await
            .with_context(|| format!("waiting for archive command {program:?}"))?;
        Ok::<_, anyhow::Error>((status, stdout_buf, stderr_buf))
    };

    let (status, stdout_buf, stderr_buf) = match tokio::time::timeout(timeout, wait_io).await {
        Ok(Ok(out)) => {
            pg_guard.disarm();
            out
        }
        Ok(Err(err)) => {
            teardown_archive_process_group(&mut child, pgid).await;
            pg_guard.disarm();
            return Err(err);
        }
        Err(_) => {
            teardown_archive_process_group(&mut child, pgid).await;
            pg_guard.disarm();
            let timeout_label = if timeout.subsec_nanos() == 0 {
                format!("{}s", timeout.as_secs())
            } else {
                format!("{}ms", timeout.as_millis())
            };
            anyhow::bail!("archive command {program:?} timed out after {timeout_label}");
        }
    };

    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr_buf);
        let snippet: String = stderr.trim().chars().take(300).collect();
        anyhow::bail!(
            "archive command {:?} exited with {}: {}",
            program,
            status,
            snippet
        );
    }
    let stdout = String::from_utf8_lossy(&stdout_buf);
    let printed_uri = stdout
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_owned);
    // Upload tools like `storagectl put {file} {uri}` print human status text on stdout
    // (`sent /path/file.jsonl to cloud:archive/...`). Only override `default_uri` when
    // stdout is a bare single-token URI without whitespace.
    let bare_printed = printed_uri
        .as_ref()
        .filter(|line| !line.chars().any(char::is_whitespace))
        .cloned();
    bare_printed.or(default_uri).or(printed_uri).ok_or_else(|| {
        anyhow::anyhow!(
            "archive command {:?} printed no URI on stdout and [archive] uri_prefix is not set",
            program
        )
    })
}

impl Daemon {
    /// Polls [`Runner::poll_events`] for every active managed run and pushes non-empty
    /// batches to `POST /v1/runs/{id}/events`, advancing `last_event_seq` in `daemon.db`.
    pub async fn flush_run_events(&mut self, now: Timestamp) -> Result<usize> {
        if self.run_events_unsupported || self.state.managed_runs.is_empty() {
            return Ok(0);
        }
        let run_ids: Vec<RunId> = self.state.managed_runs.keys().cloned().collect();
        let mut pushed = 0usize;
        for run_id in run_ids {
            if self.run_events_unsupported {
                break;
            }
            match self.flush_run_events_for(&run_id, now).await {
                Ok(n) => pushed += n,
                Err(err) => {
                    tracing::warn!("flushing live events for run {run_id}: {err:#}");
                }
            }
        }
        Ok(pushed)
    }

    pub(super) async fn flush_run_events_for(
        &mut self,
        run_id: &RunId,
        now: Timestamp,
    ) -> Result<usize> {
        if self.run_events_unsupported {
            return Ok(0);
        }
        let Some(run) = self.state.managed_runs.get(run_id).cloned() else {
            return Ok(0);
        };
        let Some(native_id) = run.native_id.as_deref() else {
            return Ok(0);
        };
        let runner = self.runners.resolve(Some(&run.runner))?;
        let mut handle = RunHandle::new(&run.runner, native_id);
        if let Some(wd) = &run.worktree_path {
            handle = handle.with_workdir(wd);
        }
        if let Some(aid) = &run.agent_id {
            handle = handle.with_agent_id(aid.clone());
        }
        let polled = match tokio::time::timeout(
            self.timing.thread_check,
            runner.poll_events(&handle, run.last_event_seq),
        )
        .await
        {
            Ok(Ok(events)) => events,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                anyhow::bail!(
                    "poll_events for run {run_id} timed out after {}s",
                    self.timing.thread_check.as_secs()
                );
            }
        };
        if polled.is_empty() {
            return Ok(0);
        }
        let mut new_events = Vec::with_capacity(polled.len());
        let mut max_seq = run.last_event_seq;
        for ev in polled {
            if ev.seq == 0 {
                continue;
            }
            max_seq = max_seq.max(ev.seq);
            let summary = clip_event_summary(&ev.summary);
            let summary = if summary.is_empty() {
                "(event)".to_owned()
            } else {
                summary
            };
            let meta = (!ev.metadata.is_empty())
                .then(|| serde_json::to_value(&ev.metadata).ok())
                .flatten()
                .map(|val| {
                    let len = serde_json::to_string(&val)
                        .map(|s| s.len())
                        .unwrap_or(usize::MAX);
                    if len <= board_proto::RUN_EVENT_META_BYTES_MAX {
                        val
                    } else {
                        serde_json::json!({
                            "truncated": true,
                            "original_bytes": len,
                        })
                    }
                });
            new_events.push(NewRunEvent {
                seq: i64::try_from(ev.seq).unwrap_or(i64::MAX),
                at: Some(ev.at),
                kind: map_runner_event_kind(ev.kind),
                summary,
                meta,
            });
        }
        if new_events.is_empty() {
            return Ok(0);
        }
        let mut pushed = 0usize;
        let mut persisted_seq = run.last_event_seq;
        for chunk in new_events.chunks(RUN_EVENTS_BATCH_MAX) {
            let batch_max = chunk
                .iter()
                .map(|e| u64::try_from(e.seq).unwrap_or(0))
                .max()
                .unwrap_or(0);
            match self
                .client()
                .push_run_events(
                    run_id,
                    &PushRunEvents {
                        events: chunk.to_vec(),
                    },
                )
                .await
            {
                Ok(_) => {
                    pushed += chunk.len();
                    if let Some(entry) = self.state.managed_runs.get_mut(run_id) {
                        entry.last_event_seq = entry.last_event_seq.max(batch_max);
                        persisted_seq = entry.last_event_seq;
                    }
                    let _ = self
                        .db
                        .save_kv_json("managed_runs", &self.state.managed_runs, now);
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                    // Structured 404 `not_found` means this specific run does not exist on
                    // the server (not that the endpoint is unsupported).
                    tracing::debug!(
                        "run {run_id} not found on server when pushing live events: {err:#}"
                    );
                    return Ok(pushed);
                }
                Err(err) if error_code(&err) == Some(ErrorCode::Invalid) => {
                    // Permanent 400 validation failure on this batch: record a Trail Rule
                    // drop and advance `last_event_seq` so newer live events are never wedged.
                    self.record_drop(
                        "run_events_rejected",
                        Some(&run.board),
                        run.task_id.as_ref(),
                        run.agent_id.as_ref(),
                        &format!("pushing live events for {run_id} rejected: {err:#}"),
                        serde_json::json!({
                            "run_id": run_id,
                            "batch_len": chunk.len(),
                            "batch_max_seq": batch_max,
                        }),
                        now,
                    );
                    if let Some(entry) = self.state.managed_runs.get_mut(run_id) {
                        entry.last_event_seq = entry.last_event_seq.max(batch_max);
                        persisted_seq = entry.last_event_seq;
                    }
                    let _ = self
                        .db
                        .save_kv_json("managed_runs", &self.state.managed_runs, now);
                }
                Err(err) if error_code(&err).is_none() && is_heartbeat_unsupported(&err) => {
                    self.run_events_unsupported = true;
                    tracing::info!(
                        "server does not support POST /v1/runs/{{id}}/events ({err:#}); disabling live run event pushing until restart"
                    );
                    return Ok(pushed);
                }
                Err(err) => return Err(err),
            }
        }
        if max_seq > persisted_seq {
            if let Some(entry) = self.state.managed_runs.get_mut(run_id) {
                entry.last_event_seq = entry.last_event_seq.max(max_seq);
            }
            let _ = self
                .db
                .save_kv_json("managed_runs", &self.state.managed_runs, now);
        }
        Ok(pushed)
    }

    /// Computes SHA-256 of `$BOARD_HOME/state/transcripts/<run_id>.jsonl` (if present) and
    /// enqueues a [`TranscriptArchiveJob`] into `daemon.db`'s `telemetry_outbox` when
    /// `[archive] enabled = true`. Deduplicates against already-queued or archived runs.
    pub fn enqueue_transcript_archive(
        &mut self,
        run_id: &RunId,
        board: Option<BoardSlug>,
        now: Timestamp,
    ) -> bool {
        if !self
            .ctx
            .config
            .archive
            .as_ref()
            .is_some_and(|cfg| cfg.enabled)
        {
            return false;
        }
        if self.archived_transcripts.contains(run_id.as_str()) {
            return false;
        }
        let path = state::transcript_path(&self.ctx.home, run_id.as_str());
        if !path.is_file() {
            return false;
        }
        if let Ok(existing) = self
            .db
            .list_telemetry_by_kind(TELEMETRY_KIND_TRANSCRIPT_ARCHIVE)
            && existing.iter().any(|item| {
                serde_json::from_str::<TranscriptArchiveJob>(&item.payload_json)
                    .is_ok_and(|job| job.run_id == *run_id)
            })
        {
            return false;
        }
        let sha256 = match compute_file_sha256(&path) {
            Ok(digest) => digest,
            Err(err) => {
                tracing::warn!(
                    "hashing transcript {} for {run_id}: {err:#}",
                    path.display()
                );
                return false;
            }
        };
        let job = TranscriptArchiveJob {
            run_id: run_id.clone(),
            board,
            file: path,
            sha256,
            uploaded_uri: None,
        };
        let Ok(payload_json) = serde_json::to_string(&job) else {
            return false;
        };
        match self
            .db
            .enqueue_telemetry(TELEMETRY_KIND_TRANSCRIPT_ARCHIVE, &payload_json, now)
        {
            Ok(_) => true,
            Err(err) => {
                tracing::warn!("enqueueing transcript archive for {run_id}: {err:#}");
                false
            }
        }
    }

    /// Scans `$BOARD_HOME/state/transcripts/*.jsonl` on startup/reconnect for local
    /// transcripts belonging to terminal (including `orphaned`) runs that do not yet have a
    /// server-recorded `transcript_uri`, enqueueing them into `telemetry_outbox` best-effort.
    pub async fn reconcile_orphaned_transcripts(&mut self, now: Timestamp) -> usize {
        self.reconcile_orphaned_transcripts_checked(now).await.0
    }

    pub(super) async fn reconcile_orphaned_transcripts_checked(
        &mut self,
        now: Timestamp,
    ) -> (usize, bool) {
        if !self
            .ctx
            .config
            .archive
            .as_ref()
            .is_some_and(|cfg| cfg.enabled)
        {
            return (0, true);
        }
        let dir = self.ctx.home.state_dir().join("transcripts");
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return (0, true);
        };
        let mut enqueued = 0usize;
        let mut complete = true;
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() || path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            let Ok(run_id) = stem.parse::<RunId>() else {
                continue;
            };
            if self.state.managed_runs.contains_key(&run_id)
                || self.archived_transcripts.contains(run_id.as_str())
            {
                continue;
            }
            match self.client().get_run(&run_id).await {
                Ok(run) if run.device != self.ctx.device => {
                    self.archived_transcripts.insert(run_id.to_string());
                }
                Ok(run) if run.state.is_terminal() => {
                    if run.transcript_uri.is_some() {
                        self.archived_transcripts.insert(run_id.to_string());
                    } else if self.enqueue_transcript_archive(&run_id, run.board, now) {
                        enqueued += 1;
                    }
                }
                Ok(_) => {
                    // Untracked local transcript for a still-active run on this device (e.g.
                    // after a hard crash before lease expiry): re-check on later ticks once
                    // the server marks it terminal/orphaned.
                    complete = false;
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                    self.archived_transcripts.insert(run_id.to_string());
                }
                Err(err) => {
                    complete = false;
                    tracing::debug!(
                        "checking orphaned transcript candidate {run_id} on server: {err:#}"
                    );
                }
            }
        }
        (enqueued, complete)
    }

    /// Best-effort bounded extraction of local token usage for a run from either its local
    /// ACP JSONL transcript (`$BOARD_HOME/state/transcripts/<run_id>.jsonl`) or T3 Code's
    /// read-only `statev2.sqlite` projection table.
    pub(super) async fn collect_local_run_tokens(
        &self,
        run_id: &RunId,
        runner_kind: &str,
        session_id: Option<&str>,
        agent_id: Option<&AgentId>,
        since: Option<Timestamp>,
        until: Option<Timestamp>,
    ) -> Option<RunTokenUsage> {
        let transcript_path = state::transcript_path(&self.ctx.home, run_id.as_str());
        let host = self.interactive_host.clone();
        let ag_dirs = self.antigravity_conversation_dirs.clone();
        let host_session_id = host.as_ref().and_then(|h| {
            let prefix = format!("{}:", h.agent_source().as_str());
            if runner_kind == h.kind() {
                session_id.map(str::to_owned).or_else(|| {
                    agent_id.and_then(|a| a.as_str().strip_prefix(&prefix).map(str::to_owned))
                })
            } else {
                agent_id.and_then(|a| a.as_str().strip_prefix(&prefix).map(str::to_owned))
            }
        });
        let antigravity_conv_id = if runner_kind == "antigravity" {
            session_id.map(str::to_owned).or_else(|| {
                agent_id.and_then(|a| a.as_str().strip_prefix("antigravity:").map(str::to_owned))
            })
        } else {
            agent_id.and_then(|a| a.as_str().strip_prefix("antigravity:").map(str::to_owned))
        };

        let transcript_task = tokio::task::spawn_blocking(move || {
            if transcript_path.is_file() {
                crate::acp_runner::read_acp_transcript_token_usage(&transcript_path)
            } else {
                None
            }
        });
        if let Ok(Ok(Some(usage))) =
            tokio::time::timeout(Duration::from_secs(2), transcript_task).await
            && usage.is_non_zero()
        {
            return Some(usage);
        }

        if let (Some(host), Some(sid)) = (host.as_ref(), host_session_id.as_deref())
            && let Ok(Some(usage)) = tokio::time::timeout(
                Duration::from_secs(2),
                host.read_session_token_usage(sid, since, until),
            )
            .await
            && usage.is_non_zero()
        {
            return Some(usage);
        }

        if let Some(conv_id) = antigravity_conv_id {
            let ag_task = tokio::task::spawn_blocking(move || {
                let conv_db = crate::runner::find_antigravity_conversation_db(&ag_dirs, &conv_id)?;
                crate::runner::read_antigravity_conversation_token_usage(&conv_db, since, until)
            });
            return tokio::time::timeout(Duration::from_secs(2), ag_task)
                .await
                .ok()
                .and_then(std::result::Result::ok)
                .flatten()
                .filter(RunTokenUsage::is_non_zero);
        }
        None
    }

    /// Best-effort `PATCH /v1/runs/{id}` attaching backfilled token usage onto a terminal
    /// run whose `outcome` does not yet carry token metrics, preserving any existing keys.
    ///
    /// Pass `known_outcome = Some(run.outcome.as_ref())` when the caller already fetched the
    /// run, or `None` to fetch `GET /v1/runs/{id}` first (returning `false` if that lookup
    /// fails so existing server outcome fields are never clobbered).
    pub(super) async fn patch_missing_run_tokens(
        &self,
        run_id: &RunId,
        known_outcome: Option<Option<&serde_json::Value>>,
        usage: RunTokenUsage,
    ) -> bool {
        if !usage.is_non_zero() {
            return false;
        }
        let fetched;
        let current = match known_outcome {
            Some(v) => v,
            None => match self.client().get_run(run_id).await {
                Ok(run) => {
                    fetched = run.outcome;
                    fetched.as_ref()
                }
                Err(err) => {
                    tracing::debug!(
                        "skipping token backfill for {run_id} because reading current outcome failed: {err:#}"
                    );
                    return false;
                }
            },
        };
        if outcome_has_tokens(current) {
            return false;
        }
        let merged = usage.merge_into_outcome_json(current);
        match self
            .client()
            .update_run(
                run_id,
                &UpdateRun {
                    outcome: Some(Some(merged)),
                    ..UpdateRun::default()
                },
            )
            .await
        {
            Ok(_) => true,
            Err(err) => {
                tracing::debug!("backfilling token usage onto run {run_id}: {err:#}");
                false
            }
        }
    }

    /// Scans recent terminal runs on this device (both orphaned/terminal managed runs and
    /// completed interactive runs) that recorded no token metrics and backfills available
    /// token usage from local ACP transcripts, T3 Code's read-only SQLite database, or
    /// Antigravity conversation SQLite databases.
    pub async fn backfill_missing_run_tokens(&mut self, now: Timestamp) -> usize {
        self.backfill_missing_run_tokens_inner(now).await.0
    }

    pub(super) async fn backfill_missing_run_tokens_inner(
        &mut self,
        now: Timestamp,
    ) -> (usize, bool) {
        /// Maximum missing-token runs probed against local SQLite/transcripts in one tick so a
        /// post-upgrade backlog drains across ticks without stalling a reconcile cycle.
        const MAX_TOKEN_BACKFILL_PROBES_PER_TICK: usize = 64;

        let runs = match self
            .client()
            .list_runs(&board_proto::RunFilter {
                device: Some(self.ctx.device.clone()),
                active: Some(false),
                limit: Some(board_proto::RUNS_LIMIT_MAX),
                ..board_proto::RunFilter::default()
            })
            .await
        {
            Ok(runs) => runs,
            Err(err) => {
                tracing::debug!("listing terminal runs for token backfill: {err:#}");
                return (0, true);
            }
        };
        if self.token_backfill_checked.len() > 2_000 {
            self.token_backfill_checked.clear();
        }
        let mut backfilled = 0usize;
        let mut probed = 0usize;
        let mut complete = true;
        for run in runs {
            if self.token_backfill_checked.contains(run.id.as_str()) {
                continue;
            }
            if outcome_has_tokens(run.outcome.as_ref())
                || matches!(
                    run.kind,
                    RunKind::Merge | RunKind::Housekeeping | RunKind::Command
                )
                || run.runner == DETERMINISTIC_RUNNER_KIND
                || run
                    .ended_at
                    .is_some_and(|ended| now - ended > TimeDelta::days(7))
            {
                self.token_backfill_checked.insert(run.id.to_string());
                continue;
            }
            if probed >= MAX_TOKEN_BACKFILL_PROBES_PER_TICK {
                complete = false;
                break;
            }
            probed += 1;
            let local_session_id = self
                .db
                .get_local_run(run.id.as_str())
                .ok()
                .flatten()
                .and_then(|rec| rec.session_id);
            let usage = self
                .collect_local_run_tokens(
                    &run.id,
                    &run.runner,
                    local_session_id.as_deref(),
                    run.agent_id.as_ref(),
                    run.started_at.or(Some(run.created_at)),
                    run.ended_at,
                )
                .await;
            if let Some(usage) = usage {
                if self
                    .patch_missing_run_tokens(&run.id, Some(run.outcome.as_ref()), usage)
                    .await
                {
                    backfilled += 1;
                    self.token_backfill_checked.insert(run.id.to_string());
                }
            } else if run
                .ended_at
                .is_some_and(|ended| now - ended >= TimeDelta::minutes(2))
            {
                self.token_backfill_checked.insert(run.id.to_string());
            }
        }
        (backfilled, complete)
    }

    /// Processes due entries in `daemon.db`'s `telemetry_outbox` (`next_retry_at <= now`):
    /// runs the configured `[archive]` command, records `transcript_uri` + `transcript_sha256`
    /// via `PATCH /v1/runs/{id}`, and backs off exponentially on transient upload/network
    /// failures.
    pub async fn flush_telemetry_outbox(&mut self, now: Timestamp) -> Result<usize> {
        let Some(archive_cfg) = self.ctx.config.archive.clone().filter(|cfg| cfg.enabled) else {
            return Ok(0);
        };
        let due = self.db.due_telemetry(now, ARCHIVE_MAX_PER_TICK)?;
        let deadline = tokio::time::Instant::now().checked_add(archive_cfg.timeout());
        let mut flushed = 0usize;
        let mut attempted = 0usize;
        for item in due {
            if attempted > 0 && deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                break;
            }
            if item.kind != TELEMETRY_KIND_TRANSCRIPT_ARCHIVE {
                continue;
            }
            let mut job: TranscriptArchiveJob = match serde_json::from_str(&item.payload_json) {
                Ok(job) => job,
                Err(err) => {
                    tracing::warn!("dropping unreadable telemetry_outbox #{} ({err})", item.id);
                    self.record_drop(
                        "telemetry_outbox_unreadable",
                        None,
                        None,
                        None,
                        &format!("unreadable transcript_archive payload: {err}"),
                        serde_json::json!({ "id": item.id, "payload": item.payload_json }),
                        now,
                    );
                    let _ = self.db.mark_telemetry_sent(item.id);
                    continue;
                }
            };
            let uri = match job.uploaded_uri.clone() {
                Some(uri) if valid_transcript_uri(&uri) => uri,
                _ => {
                    if job.uploaded_uri.is_some() {
                        job.uploaded_uri = None;
                        if let Ok(cleared) = serde_json::to_string(&job) {
                            let _ = self.db.update_telemetry_payload(item.id, &cleared);
                        }
                    }
                    if !job.file.is_file() {
                        tracing::warn!(
                            "transcript file {} for {} is missing; dropping outbox #{}",
                            job.file.display(),
                            job.run_id,
                            item.id
                        );
                        self.record_drop(
                            "transcript_archive_missing_file",
                            job.board.as_ref(),
                            None,
                            None,
                            &format!("local transcript file {} missing", job.file.display()),
                            serde_json::to_value(&job).unwrap_or_default(),
                            now,
                        );
                        let _ = self.db.mark_telemetry_sent(item.id);
                        continue;
                    }
                    attempted += 1;
                    match run_archive_command(&archive_cfg, &job).await {
                        Ok(uri) if valid_transcript_uri(&uri) => {
                            job.uploaded_uri = Some(uri.clone());
                            if let Ok(updated_payload) = serde_json::to_string(&job) {
                                let _ = self.db.update_telemetry_payload(item.id, &updated_payload);
                            }
                            uri
                        }
                        Ok(bad_uri) => {
                            let delay = archive_retry_delay(item.attempts);
                            tracing::warn!(
                                "archive command for {} returned invalid transcript_uri {:?}; retrying in {}s",
                                job.run_id,
                                bad_uri,
                                delay.num_seconds()
                            );
                            let _ = self.db.mark_telemetry_retry(item.id, now + delay);
                            continue;
                        }
                        Err(err) => {
                            let delay = archive_retry_delay(item.attempts);
                            tracing::warn!(
                                "archiving transcript for {} failed (attempt {}): {err:#}; retrying in {}s",
                                job.run_id,
                                item.attempts + 1,
                                delay.num_seconds()
                            );
                            let _ = self.db.mark_telemetry_retry(item.id, now + delay);
                            continue;
                        }
                    }
                }
            };

            attempted += 1;
            match self
                .client()
                .update_run(
                    &job.run_id,
                    &UpdateRun {
                        transcript_uri: Some(Some(uri.clone())),
                        transcript_sha256: Some(Some(job.sha256.clone())),
                        ..UpdateRun::default()
                    },
                )
                .await
            {
                Ok(_) => {
                    let _ = self.db.mark_telemetry_sent(item.id);
                    self.archived_transcripts.insert(job.run_id.to_string());
                    flushed += 1;
                    tracing::info!(
                        "archived transcript for {} to {uri} (sha256={})",
                        job.run_id,
                        &job.sha256[..12.min(job.sha256.len())]
                    );
                }
                Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                    self.record_drop(
                        "transcript_archive_run_not_found",
                        job.board.as_ref(),
                        None,
                        None,
                        &format!(
                            "run {} not found on server when recording transcript_uri",
                            job.run_id
                        ),
                        serde_json::to_value(&job).unwrap_or_default(),
                        now,
                    );
                    let _ = self.db.mark_telemetry_sent(item.id);
                }
                Err(err) if error_code(&err) == Some(ErrorCode::Forbidden) => {
                    self.record_drop(
                        "transcript_archive_forbidden",
                        job.board.as_ref(),
                        None,
                        None,
                        &format!(
                            "forbidden recording transcript_uri for {}: {err:#}",
                            job.run_id
                        ),
                        serde_json::to_value(&job).unwrap_or_default(),
                        now,
                    );
                    let _ = self.db.mark_telemetry_sent(item.id);
                }
                Err(err) if error_code(&err) == Some(ErrorCode::Invalid) => {
                    // Clear the cached URI so a fixed `[archive]` command can produce a valid
                    // URI on the next attempt instead of retrying the same bad PATCH forever.
                    job.uploaded_uri = None;
                    if let Ok(cleared) = serde_json::to_string(&job) {
                        let _ = self.db.update_telemetry_payload(item.id, &cleared);
                    }
                    let delay = archive_retry_delay(item.attempts);
                    tracing::warn!(
                        "server rejected transcript_uri for {} as invalid ({err:#}); cleared cached URI and retrying in {}s",
                        job.run_id,
                        delay.num_seconds()
                    );
                    let _ = self.db.mark_telemetry_retry(item.id, now + delay);
                }
                Err(err) => {
                    let delay = archive_retry_delay(item.attempts);
                    tracing::warn!(
                        "recording transcript_uri for {} failed (attempt {}): {err:#}; retrying in {}s",
                        job.run_id,
                        item.attempts + 1,
                        delay.num_seconds()
                    );
                    let _ = self.db.mark_telemetry_retry(item.id, now + delay);
                }
            }
        }
        Ok(flushed)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn test_archive_job(dir: &Path) -> TranscriptArchiveJob {
        let file = dir.join("run-test-archive.jsonl");
        std::fs::write(&file, b"{\"seq\":1}\n").unwrap();
        TranscriptArchiveJob {
            run_id: "run-0123456789abcdef01234567".parse().unwrap(),
            board: Some("agent-board".parse().unwrap()),
            file,
            sha256: "0".repeat(64),
            uploaded_uri: None,
        }
    }

    fn read_pid_pair(path: &Path) -> (u32, u32) {
        let text = std::fs::read_to_string(path).expect("pid file written by archive script");
        let mut parts = text.split_whitespace();
        let sh_pid: u32 = parts.next().expect("sh pid").parse().expect("sh pid u32");
        let grandchild_pid: u32 = parts
            .next()
            .expect("grandchild pid")
            .parse()
            .expect("grandchild pid u32");
        (sh_pid, grandchild_pid)
    }

    #[tokio::test]
    async fn run_archive_command_kills_process_group_grandchild_on_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pids.txt");
        let job = test_archive_job(dir.path());
        let script = format!(
            "sleep 60 &\n\
             child=$!\n\
             printf '%s %s\\n' \"$$\" \"$child\" > \"{tmp}\"\n\
             mv \"{tmp}\" \"{pid}\"\n\
             wait\n",
            tmp = dir.path().join("pids.tmp").display(),
            pid = pid_file.display(),
        );
        let cfg = ArchiveConfig {
            enabled: true,
            command: Some(vec!["sh".into(), "-c".into(), script]),
            uri_prefix: Some("cloud:archive/runs".into()),
            timeout_secs: Some(1),
        };

        let err = run_archive_command(&cfg, &job)
            .await
            .expect_err("hung archive command must time out");
        assert!(
            err.to_string().contains("timed out after 1s"),
            "unexpected timeout error: {err:#}"
        );

        let (sh_pid, grandchild_pid) = read_pid_pair(&pid_file);
        assert!(
            !crate::process_identity::raw_process_exists(grandchild_pid),
            "grandchild pid {grandchild_pid} survived archive command timeout"
        );
        assert!(
            !crate::process_identity::raw_process_group_exists(sh_pid),
            "process group {sh_pid} survived archive command timeout"
        );
    }

    #[tokio::test]
    async fn run_archive_command_escalates_to_sigkill_for_sigterm_ignoring_grandchild() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pids.txt");
        let job = test_archive_job(dir.path());
        // Direct `sh` exits on SIGTERM while grandchild ignores SIGTERM before writing its
        // PID file, forcing teardown to escalate to SIGKILL on the process group.
        let script = format!(
            "sh -c 'trap \"\" TERM; printf \"%s %s\\n\" \"$1\" \"$$\" > \"{tmp}\"; mv \"{tmp}\" \"{pid}\"; while :; do sleep 1; done' _ \"$$\" &\n\
             wait\n",
            tmp = dir.path().join("pids.tmp").display(),
            pid = pid_file.display(),
        );
        let cfg = ArchiveConfig {
            enabled: true,
            command: Some(vec!["sh".into(), "-c".into(), script]),
            uri_prefix: Some("cloud:archive/runs".into()),
            timeout_secs: None,
        };

        let err = run_archive_command_with_timeout(&cfg, &job, Duration::from_millis(500))
            .await
            .expect_err("hung archive command must time out");
        assert!(
            err.to_string().contains("timed out after 500ms"),
            "unexpected timeout error: {err:#}"
        );

        let (sh_pid, grandchild_pid) = read_pid_pair(&pid_file);
        assert!(
            !crate::process_identity::raw_process_exists(grandchild_pid),
            "SIGTERM-ignoring grandchild pid {grandchild_pid} survived SIGKILL escalation"
        );
        assert!(
            !crate::process_identity::raw_process_group_exists(sh_pid),
            "process group {sh_pid} survived SIGKILL escalation"
        );
    }

    #[tokio::test]
    async fn run_archive_command_kills_process_group_on_future_drop() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pids.txt");
        let job = test_archive_job(dir.path());
        let script = format!(
            "sleep 60 &\n\
             child=$!\n\
             printf '%s %s\\n' \"$$\" \"$child\" > \"{tmp}\"\n\
             mv \"{tmp}\" \"{pid}\"\n\
             wait\n",
            tmp = dir.path().join("pids.tmp").display(),
            pid = pid_file.display(),
        );
        let cfg = ArchiveConfig {
            enabled: true,
            command: Some(vec!["sh".into(), "-c".into(), script]),
            uri_prefix: Some("cloud:archive/runs".into()),
            timeout_secs: Some(30),
        };

        let mut fut = Box::pin(run_archive_command(&cfg, &job));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !pid_file.is_file() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for archive script to spawn grandchild"
            );
            tokio::select! {
                res = &mut fut => panic!("archive command exited unexpectedly: {res:?}"),
                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
        let (sh_pid, grandchild_pid) = read_pid_pair(&pid_file);
        assert!(crate::process_identity::raw_process_exists(grandchild_pid));

        drop(fut);

        let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while (crate::process_identity::raw_process_exists(grandchild_pid)
            || crate::process_identity::raw_process_group_exists(sh_pid))
            && tokio::time::Instant::now() < kill_deadline
        {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            !crate::process_identity::raw_process_exists(grandchild_pid),
            "grandchild pid {grandchild_pid} survived future drop"
        );
        assert!(
            !crate::process_identity::raw_process_group_exists(sh_pid),
            "process group {sh_pid} survived future drop"
        );
    }
}
