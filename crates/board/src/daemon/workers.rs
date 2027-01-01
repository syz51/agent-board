//! Shared worker eligibility and dispatcher-registration helpers used by pull-dispatch.

use super::*;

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

impl Daemon {
    /// Releases a stale legacy coordinator lease, logging a failure: the lease expires on its own.
    pub(super) async fn release(&mut self, slug: &BoardSlug) {
        match self.client().release_coordinator(slug).await {
            Ok(board) => {
                self.boards.insert(slug.clone(), board);
            }
            Err(err) => tracing::warn!("releasing the coordinator lease of {slug}: {err:#}"),
        }
    }

    /// This device's dispatch agent (`dispatch:<device>`).
    pub(super) fn dispatch_agent(&self) -> AgentId {
        AgentId::dispatch(&self.ctx.device)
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

    /// [`host_folder`] on this device, paired with the matched repo key when any.
    #[allow(dead_code)]
    pub(super) fn host_project(&self, board: &Board) -> Result<(Option<String>, PathBuf)> {
        self.check_host_project(board)
            .map_err(|missing| anyhow::anyhow!("{}", missing.detail()))
    }

    /// [`host_folder`] on this device.
    #[allow(dead_code)]
    pub(super) fn host_folder(&self, board: &Board) -> Result<PathBuf> {
        self.host_project(board).map(|(_, project)| project)
    }
}
