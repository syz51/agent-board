//! Strictly in-memory ephemeral secret prompt broker for Tailscale Web UI fallback.
//!
//! ZERO secret bytes are ever written to SQLite, event logs, or application logs.
//! Active prompts live only in memory, expire on the server's injectable clock, and
//! zeroize any transient secret values immediately on delivery, timeout, cancellation, or
//! drop.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use board_proto::{
    AgentId, CreateSecretPrompt, DeviceName, SECRET_IDEMPOTENCY_KEY_CHARS_MAX,
    SECRET_LABEL_CHARS_MAX, SECRET_PROMPT_TTL_SECS_DEFAULT, SECRET_PROMPT_TTL_SECS_MIN,
    SECRET_REASON_CHARS_MAX, SECRET_SUDO_TTL_SECS_DEFAULT, SECRET_TELEGRAM_DELAY_SECS_MAX,
    SECRET_TTL_SECS_DEFAULT, SECRET_TTL_SECS_MAX, SECRET_VALUE_BYTES_MAX, SECRET_WAIT_SECS_DEFAULT,
    SECRET_WAIT_SECS_MAX, SecretFieldSpec, SecretPromptStatus, SecretPromptView,
    SecretWaitResponse, SubmitSecretPrompt, TaskId, Timestamp, validate_secret_fields,
    validate_secret_request_id, validate_secret_session, validate_secret_url, validate_sudo_scope,
};
use chrono::TimeDelta;
use tokio::sync::{Notify, broadcast};
use zeroize::Zeroize as _;

use crate::auth::random_hex;
use crate::error::{Error, Result, conflict, invalid, not_found, refused};

/// Maximum concurrent active secret prompts in memory.
const MAX_ACTIVE_PROMPTS: usize = 64;
/// How long terminal metadata tombstones (zero secret bytes) remain readable for Web UI /
/// late waiters before eviction.
const TOMBSTONE_KEEP_SECS: i64 = 300;
/// Maximum time a direct waiter handoff value can sit in memory before eviction if the
/// waiter drops unexpectedly.
const DIRECT_HANDOFF_GRACE_SECS: i64 = 30;
/// Maximum time `POST /v1/secrets/{id}/detach` waits for an in-flight submit or decline
/// RPC to settle before returning `Pending` so callers do not hang indefinitely.
pub(crate) const DETACH_SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

/// In-memory notification sent to the Telegram notifier when a secret prompt is created or
/// reaches a terminal state. Never carries secret bytes.
#[derive(Debug, Clone)]
pub(crate) enum SecretNotice {
    Created {
        request_id: String,
        notify_at: Timestamp,
    },
    Resolved {
        request_id: String,
    },
}

/// Metadata required by the submit handler to deliver secrets to the target host daemon.
#[derive(Debug, Clone)]
pub(crate) struct SecretDeliveryMeta {
    pub request_id: String,
    pub device: DeviceName,
    pub agent: Option<AgentId>,
    pub session: String,
    pub label: String,
    pub fields: Vec<SecretFieldSpec>,
    pub sudo_scope: Option<String>,
    pub idempotency_key: Option<String>,
    pub ttl_secs: u64,
    pub detached: bool,
    pub parked_task: Option<TaskId>,
}

/// Metadata returned for `POST /v1/secrets/{id}/detach` so the server can park an associated
/// managed worker task in `doing` as `blocked`.
#[derive(Debug, Clone)]
pub(crate) struct DetachTaskMeta {
    pub device: DeviceName,
    pub agent: Option<AgentId>,
    pub label: String,
    pub task_id: Option<TaskId>,
    pub park_task_on_detach: bool,
    pub web_url: Option<String>,
}

/// Terminal outcome returned by [`SecretBroker::record_parked_task`] when a prompt already
/// reached a terminal state concurrently while SQLite was parking the task.
#[derive(Debug, Clone)]
pub(crate) struct ParkedSecretTerminal {
    pub status: SecretPromptStatus,
    pub file: Option<String>,
    pub expires_at: Option<Timestamp>,
    pub answered_locally: bool,
}

/// Expired secret prompt that had parked a task as `blocked`, drained by `sweep_once` so
/// SQLite records a Trail Rule note and updates `blocked_reason` without reopening the task.
#[derive(Debug, Clone)]
pub(crate) struct ExpiredParkedSecret {
    pub request_id: String,
    pub task_id: TaskId,
    pub label: String,
    pub device: DeviceName,
    pub agent: Option<AgentId>,
}

/// Outcome of [`SecretBroker::cancel`].
#[derive(Debug, Clone)]
pub(crate) struct CancelSecretResult {
    pub view: SecretPromptView,
    pub label: String,
    pub parked_task: Option<TaskId>,
    pub changed: bool,
}

/// Metadata used by Telegram to render or update a secret prompt notification.
#[derive(Debug, Clone)]
pub(crate) struct SecretTelegramMeta {
    pub request_id: String,
    pub device: DeviceName,
    pub agent: Option<AgentId>,
    pub label: String,
    pub reason: String,
    pub status: SecretPromptStatus,
    pub expires_at: Timestamp,
    pub telegram_message: Option<(i64, i64)>,
}

/// Zeroizes all values in a secret map and clears it.
pub(crate) fn zeroize_values(values: &mut BTreeMap<String, String>) {
    for val in values.values_mut() {
        val.zeroize();
    }
    values.clear();
}

struct PromptEntry {
    request_id: String,
    device: DeviceName,
    agent: Option<AgentId>,
    session: String,
    label: String,
    reason: String,
    fields: Vec<SecretFieldSpec>,
    url: Option<String>,
    sudo_scope: Option<String>,
    idempotency_key: Option<String>,
    ttl_secs: u64,
    created_at: Timestamp,
    expires_at: Timestamp,
    status: SecretPromptStatus,
    terminal_at: Option<Timestamp>,
    detached: bool,
    task_id: Option<TaskId>,
    park_task_on_detach: bool,
    parked_task: Option<TaskId>,
    answered_locally: bool,
    file: Option<String>,
    file_expires_at: Option<Timestamp>,
    delivered_by_daemon: bool,
    woken: bool,
    /// True while a detached decline is awaiting `device_rpc("secret.cancel")` so `/wait`
    /// callers do not observe `status: Declined, woken: false` before the daemon's `woken`
    /// result is recorded.
    wake_pending: bool,
    /// True while `submit_secret` holds a [`SubmitGuard`] across `device_rpc("secret.deliver")`
    /// (and any direct-waiter fallback), blocking concurrent submits, declines, expiry sweeps,
    /// and premature UDS cancellations until delivery completes or rolls back on drop.
    submit_in_flight: bool,
    /// One-shot fallback values held ONLY while a live `/wait` caller is connected and the
    /// target host's `board watch` daemon was unreachable. Cleared + zeroized on read or drop.
    direct_values: Option<BTreeMap<String, String>>,
    direct_values_deadline: Option<Timestamp>,
    waiters: usize,
    notify: Arc<Notify>,
    telegram_notify_at: Timestamp,
    telegram_notified: bool,
    telegram_message: Option<(i64, i64)>,
}

impl Drop for PromptEntry {
    fn drop(&mut self) {
        if let Some(ref mut values) = self.direct_values {
            zeroize_values(values);
        }
    }
}

impl PromptEntry {
    fn view(&self, public_url: Option<&str>) -> SecretPromptView {
        let web_url = public_url.map(|base| format!("{base}/secrets/{}", self.request_id));
        SecretPromptView {
            request_id: self.request_id.clone(),
            device: self.device.clone(),
            agent: self.agent.clone(),
            label: self.label.clone(),
            reason: self.reason.clone(),
            fields: self.fields.clone(),
            url: self.url.clone(),
            sudo_scope: self.sudo_scope.clone(),
            ttl_secs: self.ttl_secs,
            status: self.status,
            created_at: self.created_at,
            expires_at: self.expires_at,
            web_url,
            task_id: self.task_id.clone(),
        }
    }

    fn delivery_meta(&self) -> SecretDeliveryMeta {
        SecretDeliveryMeta {
            request_id: self.request_id.clone(),
            device: self.device.clone(),
            agent: self.agent.clone(),
            session: self.session.clone(),
            label: self.label.clone(),
            fields: self.fields.clone(),
            sudo_scope: self.sudo_scope.clone(),
            idempotency_key: self.idempotency_key.clone(),
            ttl_secs: self.ttl_secs,
            detached: self.detached,
            parked_task: self.parked_task.clone(),
        }
    }

    fn telegram_meta(&self) -> SecretTelegramMeta {
        SecretTelegramMeta {
            request_id: self.request_id.clone(),
            device: self.device.clone(),
            agent: self.agent.clone(),
            label: self.label.clone(),
            reason: self.reason.clone(),
            status: self.status,
            expires_at: self.expires_at,
            telegram_message: self.telegram_message,
        }
    }

    fn take_wait_response(&mut self) -> SecretWaitResponse {
        let values = self.direct_values.take();
        self.direct_values_deadline = None;
        SecretWaitResponse {
            request_id: self.request_id.clone(),
            status: self.status,
            file: self.file.clone(),
            expires_at: self.file_expires_at,
            delivered_by_daemon: self.delivered_by_daemon,
            woken: self.woken,
            values,
            parked_task: self.parked_task.clone(),
        }
    }

    fn pending_wait_response(&self) -> SecretWaitResponse {
        SecretWaitResponse {
            request_id: self.request_id.clone(),
            status: SecretPromptStatus::Pending,
            file: None,
            expires_at: None,
            delivered_by_daemon: false,
            woken: false,
            values: None,
            parked_task: self.parked_task.clone(),
        }
    }
}

/// Validated parameters for [`SecretBroker::create`].
pub(crate) struct ValidatedCreateSecret {
    pub request_id: String,
    pub device: DeviceName,
    pub agent: Option<AgentId>,
    pub session: String,
    pub label: String,
    pub reason: String,
    pub fields: Vec<SecretFieldSpec>,
    pub url: Option<String>,
    pub sudo_scope: Option<String>,
    pub idempotency_key: Option<String>,
    pub ttl_secs: u64,
    pub prompt_ttl_secs: u64,
    pub notify_telegram_after_secs: u64,
    pub task_id: Option<TaskId>,
    pub park_task_on_detach: bool,
}

/// Validates a `POST /v1/secrets` request at the API boundary.
pub(crate) fn validate_create(req: CreateSecretPrompt) -> Result<ValidatedCreateSecret> {
    if let Some(agent) = &req.agent {
        crate::auth::check_known_agent_id("agent", agent)?;
    }
    let request_id = match req.request_id.as_deref() {
        Some(raw) => validate_secret_request_id(raw)
            .map_err(|msg| invalid(msg, "send a path-safe request_id or omit it"))?,
        None => format!("sec-{}", random_hex::<12>()),
    };
    let session = validate_secret_session(&req.session)
        .map_err(|msg| invalid(msg, "send a sanitized path-safe session identifier"))?;
    let label = req.label.trim();
    if label.is_empty() {
        return Err(invalid("label must not be empty", "provide a short label"));
    }
    if label.chars().count() > SECRET_LABEL_CHARS_MAX {
        return Err(invalid(
            format!("label exceeds {SECRET_LABEL_CHARS_MAX} characters"),
            format!("shorten label to at most {SECRET_LABEL_CHARS_MAX} characters"),
        ));
    }
    if label.chars().any(char::is_control) {
        return Err(invalid(
            "label must not contain control characters",
            "remove control characters from label",
        ));
    }
    let reason = req.reason.trim();
    if reason.is_empty() {
        return Err(invalid(
            "reason must not be empty",
            "explain why the secret is needed",
        ));
    }
    if reason.chars().count() > SECRET_REASON_CHARS_MAX {
        return Err(invalid(
            format!("reason exceeds {SECRET_REASON_CHARS_MAX} characters"),
            format!("shorten reason to at most {SECRET_REASON_CHARS_MAX} characters"),
        ));
    }
    let fields = validate_secret_fields(&req.fields)
        .map_err(|msg| invalid(msg, "send 0-8 unique fields with non-empty labels"))?;
    let url = req
        .url
        .as_deref()
        .map(|raw| {
            validate_secret_url(raw)
                .map_err(|msg| invalid(msg, "send an http:// or https:// URL with a host"))
        })
        .transpose()?;
    let sudo_scope = req
        .sudo_scope
        .as_deref()
        .map(|raw| {
            validate_sudo_scope(raw)
                .map_err(|msg| invalid(msg, "send sudo_scope as user@host without spaces"))
        })
        .transpose()?;
    let idempotency_key = req
        .idempotency_key
        .as_deref()
        .map(|raw| {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.chars().count() > SECRET_IDEMPOTENCY_KEY_CHARS_MAX {
                return Err(invalid(
                    format!(
                        "idempotency_key must be 1-{SECRET_IDEMPOTENCY_KEY_CHARS_MAX} characters"
                    ),
                    "send a non-empty idempotency_key or omit it",
                ));
            }
            if trimmed.chars().any(char::is_control) {
                return Err(invalid(
                    "idempotency_key must not contain control characters",
                    "remove control characters from idempotency_key",
                ));
            }
            Ok(trimmed.to_owned())
        })
        .transpose()?;
    let default_ttl = if sudo_scope.is_some() {
        SECRET_SUDO_TTL_SECS_DEFAULT
    } else {
        SECRET_TTL_SECS_DEFAULT
    };
    let ttl_secs = req.ttl_secs.unwrap_or(default_ttl);
    if !(1..=SECRET_TTL_SECS_MAX).contains(&ttl_secs) {
        return Err(invalid(
            format!("ttl_secs={ttl_secs} is out of range"),
            format!("send ttl_secs between 1 and {SECRET_TTL_SECS_MAX}"),
        ));
    }
    let prompt_ttl_secs = req
        .prompt_ttl_secs
        .unwrap_or(SECRET_PROMPT_TTL_SECS_DEFAULT)
        .clamp(SECRET_PROMPT_TTL_SECS_MIN, SECRET_TTL_SECS_MAX);
    let notify_telegram_after_secs = req.notify_telegram_after_secs.unwrap_or(0);
    if notify_telegram_after_secs > SECRET_TELEGRAM_DELAY_SECS_MAX {
        return Err(invalid(
            format!("notify_telegram_after_secs={notify_telegram_after_secs} is out of range"),
            format!(
                "send notify_telegram_after_secs between 0 and {SECRET_TELEGRAM_DELAY_SECS_MAX}"
            ),
        ));
    }
    Ok(ValidatedCreateSecret {
        request_id,
        device: req.device,
        agent: req.agent,
        session,
        label: label.to_owned(),
        reason: reason.to_owned(),
        fields,
        url,
        sudo_scope,
        idempotency_key,
        ttl_secs,
        prompt_ttl_secs,
        notify_telegram_after_secs,
        task_id: req.task_id,
        park_task_on_detach: req.park_task_on_detach,
    })
}

/// Validates `GET /v1/secrets/{id}/wait?wait_secs=N`.
pub(crate) fn validate_wait_secs(wait_secs: Option<u64>) -> Result<u64> {
    let secs = wait_secs.unwrap_or(SECRET_WAIT_SECS_DEFAULT);
    if secs > SECRET_WAIT_SECS_MAX {
        return Err(invalid(
            format!("wait_secs={secs} is out of range"),
            format!("send wait_secs between 0 and {SECRET_WAIT_SECS_MAX}"),
        ));
    }
    Ok(secs)
}

/// Validates submitted secret field values against `fields` (omitting blank optional fields,
/// rejecting missing required fields, unknown fields, or oversized values).
pub(crate) fn validate_submission(
    fields: &[SecretFieldSpec],
    mut req: SubmitSecretPrompt,
) -> Result<BTreeMap<String, String>> {
    let effective_fields: Vec<SecretFieldSpec> = if fields.is_empty() {
        vec![SecretFieldSpec {
            name: "value".to_owned(),
            label: "Secret".to_owned(),
            optional: false,
        }]
    } else {
        fields.to_vec()
    };

    let allowed: HashMap<&str, bool> = effective_fields
        .iter()
        .map(|f| (f.name.as_str(), f.optional))
        .collect();

    if let Some(unknown_key) = req
        .values
        .keys()
        .find(|key| !allowed.contains_key(key.as_str()))
        .cloned()
    {
        zeroize_values(&mut req.values);
        return Err(invalid(
            format!("unknown secret field {unknown_key:?}"),
            "submit only the fields declared by this secret request",
        ));
    }

    let mut out = BTreeMap::new();
    for field in &effective_fields {
        match req.values.remove(&field.name) {
            Some(mut val) => {
                if val.len() > SECRET_VALUE_BYTES_MAX {
                    val.zeroize();
                    zeroize_values(&mut req.values);
                    zeroize_values(&mut out);
                    return Err(invalid(
                        format!(
                            "field {:?} exceeds {SECRET_VALUE_BYTES_MAX} bytes",
                            field.name
                        ),
                        format!("keep each secret field under {SECRET_VALUE_BYTES_MAX} bytes"),
                    ));
                }
                if val.is_empty() {
                    if !field.optional {
                        val.zeroize();
                        zeroize_values(&mut req.values);
                        zeroize_values(&mut out);
                        return Err(invalid(
                            format!("field {:?} is required", field.name),
                            format!("enter a value for {}", field.label),
                        ));
                    }
                    val.zeroize();
                } else {
                    out.insert(field.name.clone(), val);
                }
            }
            None => {
                if !field.optional {
                    zeroize_values(&mut req.values);
                    zeroize_values(&mut out);
                    return Err(invalid(
                        format!("field {:?} is required", field.name),
                        format!("enter a value for {}", field.label),
                    ));
                }
            }
        }
    }
    zeroize_values(&mut req.values);
    Ok(out)
}

#[derive(Default)]
struct BrokerInner {
    prompts: HashMap<String, PromptEntry>,
    expired_parked: Vec<ExpiredParkedSecret>,
}

/// In-memory broker shared across handlers on [`crate::state::AppState`].
#[derive(Clone)]
pub(crate) struct SecretBroker {
    inner: Arc<Mutex<BrokerInner>>,
    notices: broadcast::Sender<SecretNotice>,
}

impl Default for SecretBroker {
    fn default() -> Self {
        Self::new()
    }
}

struct WaiterGuard {
    inner: Arc<Mutex<BrokerInner>>,
    request_id: String,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = guard.prompts.get_mut(&self.request_id) {
            entry.waiters = entry.waiters.saturating_sub(1);
        }
    }
}

/// Releases `/wait` callers once a detached decline finishes its `device_rpc("secret.cancel")`
/// call (or if the handler future is dropped early), recording `woken` atomically before
/// waiters unblock so a still-alive `board mcp` waiter does not fire a duplicate wake.
pub(crate) struct DeclineGuard {
    inner: Arc<Mutex<BrokerInner>>,
    request_id: String,
    finished: bool,
}

impl DeclineGuard {
    pub(crate) fn finish(mut self, woken: bool) {
        self.finished = true;
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = guard.prompts.get_mut(&self.request_id) {
            entry.woken = woken;
            entry.wake_pending = false;
            entry.notify.notify_waiters();
        }
    }
}

impl Drop for DeclineGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = guard.prompts.get_mut(&self.request_id) {
                entry.wake_pending = false;
                entry.notify.notify_waiters();
            }
        }
    }
}

/// RAII guard for an in-flight `POST /v1/secrets/{id}/submit` delivery.
///
/// While held, `PromptEntry::submit_in_flight` is `true`, blocking concurrent submits,
/// declines, expiry sweeps, and premature UDS cancellations until delivery either completes
/// via [`Self::complete_daemon_delivery`] / [`Self::complete_direct_waiter_delivery`] or rolls
/// back cleanly on drop if validation, RPC, or the request future fails.
pub(crate) struct SubmitGuard {
    inner: Arc<Mutex<BrokerInner>>,
    notices: broadcast::Sender<SecretNotice>,
    request_id: String,
    finished: bool,
}

impl SubmitGuard {
    /// Marks the guarded prompt as `Saved` after the target host daemon wrote the `0600` file
    /// via `device_rpc("secret.deliver")`. Stores zero secret bytes. Returns `(view, parked_task)`
    /// where `parked_task` was atomically taken under the broker lock so callers unblock at most once.
    pub(crate) fn complete_daemon_delivery(
        mut self,
        file: String,
        file_expires_at: Timestamp,
        woken: bool,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Result<(SecretPromptView, Option<TaskId>)> {
        self.finished = true;
        let (view, parked_task) = {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(entry) = guard.prompts.get_mut(&self.request_id) else {
                return Err(not_found(
                    format!("no secret request {}", self.request_id),
                    "the request may have expired",
                ));
            };
            entry.submit_in_flight = false;
            if entry.status != SecretPromptStatus::Pending {
                entry.notify.notify_waiters();
                return Err(conflict(
                    format!(
                        "secret request {} is already {:?}",
                        self.request_id, entry.status
                    ),
                    "no further submission is needed",
                ));
            }
            entry.status = SecretPromptStatus::Saved;
            entry.terminal_at = Some(now);
            entry.file = Some(file);
            entry.file_expires_at = Some(file_expires_at);
            entry.delivered_by_daemon = true;
            entry.woken = woken;
            let parked_task = entry.parked_task.take();
            entry.notify.notify_waiters();
            (entry.view(public_url), parked_task)
        };
        let _ = self.notices.send(SecretNotice::Resolved {
            request_id: self.request_id.clone(),
        });
        Ok((view, parked_task))
    }

    /// Fallback when `board watch` is offline on the target host: hands off secret values
    /// strictly in memory to an actively connected `/wait` caller for one-shot consumption.
    pub(crate) fn complete_direct_waiter_delivery(
        mut self,
        mut values: BTreeMap<String, String>,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Result<(SecretPromptView, Option<TaskId>)> {
        self.finished = true;
        let (view, parked_task) = {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(entry) = guard.prompts.get_mut(&self.request_id) else {
                zeroize_values(&mut values);
                return Err(not_found(
                    format!("no secret request {}", self.request_id),
                    "the request may have expired",
                ));
            };
            entry.submit_in_flight = false;
            if entry.status != SecretPromptStatus::Pending {
                zeroize_values(&mut values);
                entry.notify.notify_waiters();
                return Err(conflict(
                    format!(
                        "secret request {} is already {:?}",
                        self.request_id, entry.status
                    ),
                    "no further submission is needed",
                ));
            }
            if entry.waiters == 0 {
                zeroize_values(&mut values);
                entry.notify.notify_waiters();
                return Err(refused(
                    format!(
                        "device {} is offline and no local secret waiter is connected",
                        entry.device
                    ),
                    format!(
                        "ensure `board watch` is running on {} or retry while `request_secret` is waiting",
                        entry.device
                    ),
                ));
            }
            entry.status = SecretPromptStatus::Saved;
            entry.terminal_at = Some(now);
            entry.delivered_by_daemon = false;
            entry.woken = false;
            entry.file_expires_at = Some(now + TimeDelta::seconds(entry.ttl_secs as i64));
            entry.direct_values = Some(values);
            entry.direct_values_deadline =
                Some(now + TimeDelta::seconds(DIRECT_HANDOFF_GRACE_SECS));
            let parked_task = entry.parked_task.take();
            entry.notify.notify_waiters();
            (entry.view(public_url), parked_task)
        };
        let _ = self.notices.send(SecretNotice::Resolved {
            request_id: self.request_id.clone(),
        });
        Ok((view, parked_task))
    }
}

impl Drop for SubmitGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = guard.prompts.get_mut(&self.request_id) {
                entry.submit_in_flight = false;
                entry.notify.notify_waiters();
            }
        }
    }
}

impl SecretBroker {
    pub(crate) fn new() -> Self {
        let (notices, _) = broadcast::channel(128);
        Self {
            inner: Arc::new(Mutex::new(BrokerInner::default())),
            notices,
        }
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<SecretNotice> {
        self.notices.subscribe()
    }

    /// Locks the broker state, runs [`Self::sweep_locked`], invokes `f`, releases the lock, and
    /// unconditionally broadcasts every `SecretNotice::Resolved` collected by the sweep before
    /// returning `f`'s result. Every method that sweeps goes through this helper so early returns
    /// inside `f` can never drop resolved notices.
    fn with_swept_lock<R>(&self, now: Timestamp, f: impl FnOnce(&mut BrokerInner) -> R) -> R {
        let mut resolved = Vec::new();
        let out = {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            Self::sweep_locked(&mut guard, now, &mut resolved);
            f(&mut guard)
        };
        for notice in resolved {
            let _ = self.notices.send(notice);
        }
        out
    }

    /// Expires past-due pending prompts, clears stale one-shot values, and prunes old tombstones.
    #[cfg(test)]
    pub(crate) fn sweep(&self, now: Timestamp) {
        self.with_swept_lock(now, |_| {});
    }

    /// Sweeps expired prompts and drains any expired prompts that had parked a task as `blocked`.
    pub(crate) fn drain_expired_parked(&self, now: Timestamp) -> Vec<ExpiredParkedSecret> {
        self.with_swept_lock(now, |guard| std::mem::take(&mut guard.expired_parked))
    }

    /// Returns `true` when `id` is currently tracked in memory (either `Pending` or within its
    /// short terminal tombstone window while in-flight SQLite resolution completes).
    ///
    /// Used by [`crate::sweep_once`] to reconcile SQLite tasks parked on secret requests that
    /// were lost across a `board-server` restart without racing against active prompts or
    /// concurrent submit/decline/cancel/timeout handlers settling SQLite.
    pub(crate) fn has_request(&self, id: &str) -> bool {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.prompts.contains_key(id)
    }

    fn sweep_locked(guard: &mut BrokerInner, now: Timestamp, resolved: &mut Vec<SecretNotice>) {
        let mut newly_expired_parked = Vec::new();
        for entry in guard.prompts.values_mut() {
            if entry.status == SecretPromptStatus::Pending
                && !entry.submit_in_flight
                && now >= entry.expires_at
            {
                entry.status = SecretPromptStatus::TimedOut;
                entry.terminal_at = Some(now);
                if let Some(task_id) = entry.parked_task.take() {
                    newly_expired_parked.push(ExpiredParkedSecret {
                        request_id: entry.request_id.clone(),
                        task_id,
                        label: entry.label.clone(),
                        device: entry.device.clone(),
                        agent: entry.agent.clone(),
                    });
                }
                entry.notify.notify_waiters();
                resolved.push(SecretNotice::Resolved {
                    request_id: entry.request_id.clone(),
                });
            }
            if let Some(deadline) = entry.direct_values_deadline
                && now >= deadline
                && let Some(ref mut vals) = entry.direct_values
            {
                zeroize_values(vals);
                entry.direct_values = None;
                entry.direct_values_deadline = None;
            }
        }
        guard.expired_parked.extend(newly_expired_parked);
        let keep = TimeDelta::seconds(TOMBSTONE_KEEP_SECS);
        guard.prompts.retain(|_, entry| {
            if entry.status == SecretPromptStatus::Pending {
                return true;
            }
            let ended = entry.terminal_at.unwrap_or(entry.expires_at);
            now - ended < keep
        });
    }

    /// Creates a new in-memory secret prompt (or returns an existing pending prompt with the
    /// same `(device, session, idempotency_key)` or matching task-scoped key).
    pub(crate) fn create(
        &self,
        req: ValidatedCreateSecret,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Result<SecretPromptView> {
        let (view, notices) = self.with_swept_lock(now, |guard| {
            if let Some(idem) = req.idempotency_key.as_deref()
                && let Some(existing) = guard.prompts.values_mut().find(|e| {
                    e.status == SecretPromptStatus::Pending
                        && e.device == req.device
                        && e.session == req.session
                        && e.agent == req.agent
                        && e.idempotency_key.as_deref() == Some(idem)
                })
            {
                if existing.task_id.is_none() {
                    existing.task_id = req.task_id.clone();
                }
                existing.park_task_on_detach |= req.park_task_on_detach;
                return Ok((existing.view(public_url), Vec::new()));
            }

            let mut notices = Vec::new();
            if let Some(task_id) = req.task_id.as_ref() {
                let matches_key = |e: &PromptEntry| match (&req.idempotency_key, &req.sudo_scope) {
                    (Some(idem), _) => e.idempotency_key.as_deref() == Some(idem.as_str()),
                    (None, Some(scope)) => e.sudo_scope.as_deref() == Some(scope.as_str()),
                    (None, None) => e.label == req.label,
                };
                if let Some(existing) = guard.prompts.values_mut().find(|e| {
                    e.status == SecretPromptStatus::Pending
                        && e.task_id.as_ref() == Some(task_id)
                        && e.device == req.device
                        && matches_key(e)
                        && (e.agent == req.agent || e.detached)
                }) {
                    if existing.agent != req.agent {
                        existing.agent = req.agent.clone();
                        existing.session = req.session.clone();
                        existing.detached = false;
                    }
                    existing.park_task_on_detach |= req.park_task_on_detach;
                    return Ok((existing.view(public_url), Vec::new()));
                }
                // Cancel any superseded detached pending card on another device for the same
                // task and key so Web UI and Telegram do not accumulate duplicate pending cards.
                for existing in guard.prompts.values_mut() {
                    if existing.status == SecretPromptStatus::Pending
                        && !existing.submit_in_flight
                        && existing.detached
                        && existing.task_id.as_ref() == Some(task_id)
                        && existing.device != req.device
                        && matches_key(existing)
                    {
                        existing.status = SecretPromptStatus::Cancelled;
                        existing.terminal_at = Some(now);
                        existing.parked_task = None;
                        existing.notify.notify_waiters();
                        notices.push(SecretNotice::Resolved {
                            request_id: existing.request_id.clone(),
                        });
                    }
                }
            }

            if guard.prompts.contains_key(&req.request_id) {
                return Err(conflict(
                    format!("secret request {} already exists", req.request_id),
                    "use a fresh request_id or omit it to let the server generate one",
                ));
            }
            let active_count = guard
                .prompts
                .values()
                .filter(|e| e.status == SecretPromptStatus::Pending)
                .count();
            if active_count >= MAX_ACTIVE_PROMPTS {
                return Err(refused(
                    "too many active secret prompts",
                    "complete or cancel existing secret prompts and retry",
                ));
            }
            let expires_at = now + TimeDelta::seconds(req.prompt_ttl_secs as i64);
            let telegram_notify_at =
                now + TimeDelta::seconds(req.notify_telegram_after_secs as i64);
            let entry = PromptEntry {
                request_id: req.request_id.clone(),
                device: req.device,
                agent: req.agent,
                session: req.session,
                label: req.label,
                reason: req.reason,
                fields: req.fields,
                url: req.url,
                sudo_scope: req.sudo_scope,
                idempotency_key: req.idempotency_key,
                ttl_secs: req.ttl_secs,
                created_at: now,
                expires_at,
                status: SecretPromptStatus::Pending,
                terminal_at: None,
                detached: false,
                task_id: req.task_id,
                park_task_on_detach: req.park_task_on_detach,
                parked_task: None,
                answered_locally: false,
                file: None,
                file_expires_at: None,
                delivered_by_daemon: false,
                woken: false,
                wake_pending: false,
                submit_in_flight: false,
                direct_values: None,
                direct_values_deadline: None,
                waiters: 0,
                notify: Arc::new(Notify::new()),
                telegram_notify_at,
                telegram_notified: false,
                telegram_message: None,
            };
            let view = entry.view(public_url);
            notices.push(SecretNotice::Created {
                request_id: entry.request_id.clone(),
                notify_at: telegram_notify_at,
            });
            guard.prompts.insert(req.request_id, entry);
            Ok((view, notices))
        })?;
        for notice in notices {
            let _ = self.notices.send(notice);
        }
        Ok(view)
    }

    /// Lists all active (`Pending`) secret prompts, newest first. Never returns secret bytes.
    pub(crate) fn list_pending(
        &self,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Vec<SecretPromptView> {
        let mut views = self.with_swept_lock(now, |guard| {
            guard
                .prompts
                .values()
                .filter(|e| e.status == SecretPromptStatus::Pending)
                .map(|e| e.view(public_url))
                .collect::<Vec<_>>()
        });
        views.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.request_id.cmp(&b.request_id))
        });
        views
    }

    /// Returns one secret prompt's metadata view and owner `(device, agent)`.
    pub(crate) fn get(
        &self,
        id: &str,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Result<(SecretPromptView, DeviceName, Option<AgentId>)> {
        let res = self.with_swept_lock(now, |guard| {
            guard
                .prompts
                .get(id)
                .map(|e| (e.view(public_url), e.device.clone(), e.agent.clone()))
        });
        res.ok_or_else(|| {
            not_found(
                format!("no secret request {id}"),
                "the request may have expired or been cleared on server restart",
            )
        })
    }

    /// Marks `id` as having an in-flight submission and returns delivery metadata plus an RAII
    /// [`SubmitGuard`] that clears the in-flight flag on drop if delivery does not complete.
    ///
    /// Rejects non-pending, expired, or already-submitting prompts.
    pub(crate) fn begin_submit(
        &self,
        id: &str,
        now: Timestamp,
    ) -> Result<(SecretDeliveryMeta, SubmitGuard)> {
        self.with_swept_lock(now, |guard| match guard.prompts.get_mut(id) {
            None => Err(not_found(
                format!("no secret request {id}"),
                "the request may have expired or been cancelled",
            )),
            Some(entry) if entry.status != SecretPromptStatus::Pending => Err(conflict(
                format!("secret request {id} is already {:?}", entry.status),
                "no further submission is needed",
            )),
            Some(entry) if entry.submit_in_flight => Err(conflict(
                format!("secret request {id} submission is already in flight"),
                "wait for the in-flight submission to finish",
            )),
            Some(entry) => {
                entry.submit_in_flight = true;
                let submit_guard = SubmitGuard {
                    inner: Arc::clone(&self.inner),
                    notices: self.notices.clone(),
                    request_id: entry.request_id.clone(),
                    finished: false,
                };
                Ok((entry.delivery_meta(), submit_guard))
            }
        })
    }

    /// Whether a live `/wait` long-poll connection is currently waiting on `id`.
    pub(crate) fn has_waiter(&self, id: &str) -> bool {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.prompts.get(id).is_some_and(|e| e.waiters > 0)
    }

    /// Marks `id` as `Declined` and returns `(view, delivery_meta, guard)` so the handler can
    /// notify the target host daemon (to cancel any local UDS card and wake if detached) before
    /// unblocking `/wait` callers via [`DeclineGuard::finish`].
    pub(crate) fn begin_decline(
        &self,
        id: &str,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Result<(SecretPromptView, SecretDeliveryMeta, DeclineGuard)> {
        let out = self.with_swept_lock(now, |guard| {
            let Some(entry) = guard.prompts.get_mut(id) else {
                return Err(not_found(
                    format!("no secret request {id}"),
                    "the request may have expired or been cancelled",
                ));
            };
            if entry.status != SecretPromptStatus::Pending {
                return Err(conflict(
                    format!("secret request {id} is already {:?}", entry.status),
                    "no further action is needed",
                ));
            }
            if entry.submit_in_flight {
                return Err(conflict(
                    format!("secret request {id} submission is already in flight"),
                    "wait for the in-flight submission to finish",
                ));
            }
            entry.status = SecretPromptStatus::Declined;
            entry.terminal_at = Some(now);
            entry.wake_pending = true;
            let mut meta = entry.delivery_meta();
            meta.parked_task = entry.parked_task.take();
            let decline_guard = DeclineGuard {
                inner: Arc::clone(&self.inner),
                request_id: entry.request_id.clone(),
                finished: false,
            };
            Ok((entry.view(public_url), meta, decline_guard))
        })?;
        let _ = self.notices.send(SecretNotice::Resolved {
            request_id: id.to_owned(),
        });
        Ok(out)
    }

    /// Cancels `id` (or marks it `Saved` without values when `answered_locally = true`).
    ///
    /// While a Web UI submission is in flight (`submit_in_flight = true`), leaves `status` as
    /// `Pending` and returns the current view unchanged so a local UDS card dismissal triggered
    /// by `board watch`'s `secret.deliver` handler cannot cancel the in-flight delivery or cause
    /// a `409 Conflict` on completion.
    pub(crate) fn cancel(
        &self,
        id: &str,
        answered_locally: bool,
        now: Timestamp,
        public_url: Option<&str>,
    ) -> Result<CancelSecretResult> {
        let (out, changed_status) = self.with_swept_lock(now, |guard| {
            let Some(entry) = guard.prompts.get_mut(id) else {
                return Err(not_found(
                    format!("no secret request {id}"),
                    "the request may have expired",
                ));
            };
            let new_status = if answered_locally {
                SecretPromptStatus::Saved
            } else {
                SecretPromptStatus::Cancelled
            };
            let (changed, parked_task) =
                if entry.status == SecretPromptStatus::Pending && !entry.submit_in_flight {
                    entry.status = new_status;
                    entry.terminal_at = Some(now);
                    entry.answered_locally = answered_locally;
                    let parked = entry.parked_task.take();
                    entry.notify.notify_waiters();
                    (Some(new_status), parked)
                } else {
                    (None, None)
                };
            Ok((
                CancelSecretResult {
                    view: entry.view(public_url),
                    label: entry.label.clone(),
                    parked_task,
                    changed: changed.is_some(),
                },
                changed,
            ))
        })?;
        if changed_status.is_some() {
            let _ = self.notices.send(SecretNotice::Resolved {
                request_id: id.to_owned(),
            });
        }
        Ok(out)
    }

    /// Reads task-parking metadata for `id` (used by `POST /v1/secrets/{id}/detach`).
    pub(crate) fn detach_task_meta(
        &self,
        id: &str,
        public_url: Option<&str>,
    ) -> Option<DetachTaskMeta> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.prompts.get(id)?;
        let web_url = public_url.map(|base| format!("{base}/secrets/{}", entry.request_id));
        Some(DetachTaskMeta {
            device: entry.device.clone(),
            agent: entry.agent.clone(),
            label: entry.label.clone(),
            task_id: entry.task_id.clone(),
            park_task_on_detach: entry.park_task_on_detach,
            web_url,
        })
    }

    /// Linearizably binds `task_id` as the task parked on `id`.
    ///
    /// Returns `None` if `id` is still `Pending` (meaning future submit/decline/cancel/expiry
    /// transitions will observe `parked_task = Some(task_id)` and unblock/update SQLite).
    /// Returns `Some(ParkedSecretTerminal)` if `id` ALREADY transitioned to a terminal state
    /// concurrently while SQLite was parking `task_id`, so the caller resolves SQLite at once.
    pub(crate) fn record_parked_task(
        &self,
        id: &str,
        task_id: TaskId,
        now: Timestamp,
    ) -> Option<ParkedSecretTerminal> {
        self.with_swept_lock(now, |guard| {
            let Some(entry) = guard.prompts.get_mut(id) else {
                return Some(ParkedSecretTerminal {
                    status: SecretPromptStatus::TimedOut,
                    file: None,
                    expires_at: None,
                    answered_locally: false,
                });
            };
            if entry.status == SecretPromptStatus::Pending {
                entry.task_id = Some(task_id.clone());
                entry.parked_task = Some(task_id);
                None
            } else {
                Some(ParkedSecretTerminal {
                    status: entry.status,
                    file: entry.file.clone(),
                    expires_at: entry.file_expires_at,
                    answered_locally: entry.answered_locally,
                })
            }
        })
    }

    /// Atomically marks `id` as `detached = true` and returns its wait response.
    ///
    /// If the prompt already reached a terminal state with no pending decline wake, returns
    /// that terminal response immediately. If `submit_secret` (`submit_in_flight`) or
    /// `begin_decline` (`wake_pending`) is currently in flight, waits up to `settle_timeout`
    /// (or until `stopped` resolves) via `entry.notify` so callers receive the finalized
    /// `Saved`/`Declined` response with accurate `woken` state instead of a premature
    /// `Pending` or `Declined(woken = false)`.
    pub(crate) async fn detach(
        &self,
        id: &str,
        settle_timeout: Duration,
        now_fn: impl Fn() -> Timestamp,
        stopped: impl Future<Output = ()>,
    ) -> Result<SecretWaitResponse> {
        enum DetachInit {
            Immediate(SecretWaitResponse),
            Park(Arc<Notify>),
        }

        let deadline = tokio::time::Instant::now() + settle_timeout;
        tokio::pin!(stopped);

        let notify = match self.with_swept_lock(now_fn(), |guard| {
            let Some(entry) = guard.prompts.get_mut(id) else {
                return Err(not_found(
                    format!("no secret request {id}"),
                    "the request may have expired",
                ));
            };
            entry.detached = true;
            if !entry.submit_in_flight && !entry.wake_pending {
                return Ok(DetachInit::Immediate(entry.take_wait_response()));
            }
            Ok(DetachInit::Park(Arc::clone(&entry.notify)))
        })? {
            DetachInit::Immediate(resp) => return Ok(resp),
            DetachInit::Park(notify) => notify,
        };

        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(resp) =
                self.with_swept_lock(now_fn(), |guard| match guard.prompts.get_mut(id) {
                    None => Err(not_found(
                        format!("no secret request {id}"),
                        "the request may have expired",
                    )),
                    Some(entry) if !entry.submit_in_flight && !entry.wake_pending => {
                        Ok(Some(entry.take_wait_response()))
                    }
                    Some(entry)
                        if settle_timeout.is_zero() || tokio::time::Instant::now() >= deadline =>
                    {
                        Ok(Some(entry.pending_wait_response()))
                    }
                    Some(_) => Ok(None),
                })?
            {
                return Ok(resp);
            }

            let sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(sleep);
            tokio::select! {
                () = &mut notified => {}
                () = &mut sleep => {
                    return self.with_swept_lock(now_fn(), |guard| match guard.prompts.get_mut(id) {
                        Some(entry) => {
                            if entry.submit_in_flight || entry.wake_pending {
                                Ok(entry.pending_wait_response())
                            } else {
                                Ok(entry.take_wait_response())
                            }
                        }
                        None => Err(not_found(
                            format!("no secret request {id}"),
                            "the request may have expired",
                        )),
                    });
                }
                () = &mut stopped => {
                    return Err(Error::Internal("board server is shutting down".into()));
                }
            }
        }
    }

    /// Long-polls for `id` to reach a terminal state, waiting up to `wait_secs` or until
    /// `stopped` resolves. Tracks active waiters via RAII so `submit` knows whether a direct
    /// local waiter is listening.
    pub(crate) async fn wait(
        &self,
        id: &str,
        wait_secs: u64,
        now_fn: impl Fn() -> Timestamp,
        stopped: impl Future<Output = ()>,
    ) -> Result<SecretWaitResponse> {
        enum WaitInit {
            Immediate(SecretWaitResponse),
            Park(Arc<Notify>, WaiterGuard),
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(wait_secs);
        tokio::pin!(stopped);

        let (notify, _guard) = match self.with_swept_lock(now_fn(), |guard| {
            let Some(entry) = guard.prompts.get_mut(id) else {
                return Err(not_found(
                    format!("no secret request {id}"),
                    "the request may have expired",
                ));
            };
            if entry.status != SecretPromptStatus::Pending && !entry.wake_pending {
                return Ok(WaitInit::Immediate(entry.take_wait_response()));
            }
            entry.waiters += 1;
            let notify = Arc::clone(&entry.notify);
            Ok(WaitInit::Park(
                notify,
                WaiterGuard {
                    inner: Arc::clone(&self.inner),
                    request_id: id.to_owned(),
                },
            ))
        })? {
            WaitInit::Immediate(resp) => return Ok(resp),
            WaitInit::Park(notify, guard) => (notify, guard),
        };

        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(resp) =
                self.with_swept_lock(now_fn(), |guard| match guard.prompts.get_mut(id) {
                    None => Err(not_found(
                        format!("no secret request {id}"),
                        "the request may have expired",
                    )),
                    Some(entry)
                        if entry.status != SecretPromptStatus::Pending && !entry.wake_pending =>
                    {
                        Ok(Some(entry.take_wait_response()))
                    }
                    Some(entry) if wait_secs == 0 || tokio::time::Instant::now() >= deadline => {
                        if entry.wake_pending {
                            Ok(Some(entry.pending_wait_response()))
                        } else {
                            Ok(Some(entry.take_wait_response()))
                        }
                    }
                    Some(_) => Ok(None),
                })?
            {
                return Ok(resp);
            }

            let sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(sleep);
            tokio::select! {
                () = &mut notified => {}
                () = &mut sleep => {
                    let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(entry) = guard.prompts.get_mut(id) {
                        if entry.wake_pending {
                            return Ok(entry.pending_wait_response());
                        }
                        return Ok(entry.take_wait_response());
                    }
                    return Err(not_found(
                        format!("no secret request {id}"),
                        "the request may have expired",
                    ));
                }
                () = &mut stopped => {
                    return Err(Error::Internal("board server is shutting down".into()));
                }
            }
        }
    }

    /// Claims one-time Telegram notification rights for `id` if it is still `Pending`, due,
    /// and not yet notified.
    pub(crate) fn claim_telegram_notify(
        &self,
        id: &str,
        now: Timestamp,
    ) -> Option<SecretTelegramMeta> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.prompts.get_mut(id)?;
        if entry.status != SecretPromptStatus::Pending
            || entry.telegram_notified
            || now >= entry.expires_at
            || now < entry.telegram_notify_at
        {
            return None;
        }
        entry.telegram_notified = true;
        Some(entry.telegram_meta())
    }

    /// Records the sent Telegram `(chat_id, message_id)` and returns the current metadata
    /// (so if the prompt resolved mid-send, Telegram can edit the message immediately).
    pub(crate) fn set_telegram_message(
        &self,
        id: &str,
        chat_id: i64,
        message_id: i64,
    ) -> Option<SecretTelegramMeta> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.prompts.get_mut(id)?;
        entry.telegram_message = Some((chat_id, message_id));
        Some(entry.telegram_meta())
    }

    /// Returns Telegram metadata for `id` (used when editing a resolved prompt's message).
    pub(crate) fn telegram_meta(&self, id: &str) -> Option<SecretTelegramMeta> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.prompts.get(id).map(PromptEntry::telegram_meta)
    }

    /// Returns `true` if `(chat_id, message_id)` is a Telegram notification message sent for
    /// a secret prompt (so replies in Telegram chat text are refused and never stored).
    pub(crate) fn is_telegram_message(&self, chat_id: i64, message_id: i64) -> bool {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .prompts
            .values()
            .any(|e| e.telegram_message == Some((chat_id, message_id)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_create(request_id: &str, idem: Option<&str>) -> ValidatedCreateSecret {
        validate_create(CreateSecretPrompt {
            request_id: Some(request_id.to_owned()),
            device: "laptop-a".parse().unwrap(),
            agent: Some("t3:thread-1".parse().unwrap()),
            session: "t3_thread-1".to_owned(),
            label: "Sudo password".to_owned(),
            reason: "Install service".to_owned(),
            fields: vec![
                SecretFieldSpec {
                    name: "password".to_owned(),
                    label: "Password".to_owned(),
                    optional: false,
                },
                SecretFieldSpec {
                    name: "otp".to_owned(),
                    label: "OTP".to_owned(),
                    optional: true,
                },
            ],
            url: Some("https://example.com/auth".to_owned()),
            sudo_scope: Some("alice@laptop-a".to_owned()),
            idempotency_key: idem.map(str::to_owned),
            ttl_secs: None,
            prompt_ttl_secs: Some(60),
            notify_telegram_after_secs: Some(15),
            task_id: None,
            park_task_on_detach: false,
        })
        .unwrap()
    }

    #[test]
    fn broker_expiry_idempotency_telegram_delay_and_field_validation() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        let view = broker
            .create(
                sample_create("sec-1", Some("idem-1")),
                t0,
                Some("https://board.example.ts.net"),
            )
            .unwrap();
        assert_eq!(view.ttl_secs, SECRET_SUDO_TTL_SECS_DEFAULT);
        assert_eq!(
            view.web_url.as_deref(),
            Some("https://board.example.ts.net/secrets/sec-1")
        );

        // Idempotent duplicate returns the existing pending prompt.
        let dup = broker
            .create(
                sample_create("sec-2", Some("idem-1")),
                t0 + TimeDelta::seconds(1),
                Some("https://board.example.ts.net"),
            )
            .unwrap();
        assert_eq!(dup.request_id, "sec-1");

        // Telegram notification respects delay (15s) and claims once.
        assert!(
            broker
                .claim_telegram_notify("sec-1", t0 + TimeDelta::seconds(5))
                .is_none()
        );
        assert!(
            broker
                .claim_telegram_notify("sec-1", t0 + TimeDelta::seconds(15))
                .is_some()
        );
        assert!(
            broker
                .claim_telegram_notify("sec-1", t0 + TimeDelta::seconds(16))
                .is_none()
        );
        broker.set_telegram_message("sec-1", 1001, 42);
        assert!(broker.is_telegram_message(1001, 42));
        assert!(!broker.is_telegram_message(1001, 43));

        // Optional blank field is omitted; unknown field and missing required field are rejected.
        let (meta, submit_guard) = broker
            .begin_submit("sec-1", t0 + TimeDelta::seconds(20))
            .unwrap();
        drop(submit_guard);
        let ok = validate_submission(
            &meta.fields,
            SubmitSecretPrompt {
                values: BTreeMap::from([
                    ("password".to_owned(), "pw".to_owned()),
                    ("otp".to_owned(), String::new()),
                ]),
            },
        )
        .unwrap();
        assert_eq!(
            ok,
            BTreeMap::from([("password".to_owned(), "pw".to_owned())])
        );
        assert!(
            validate_submission(
                &meta.fields,
                SubmitSecretPrompt {
                    values: BTreeMap::from([("password".to_owned(), String::new())]),
                },
            )
            .is_err()
        );
        assert!(
            validate_submission(
                &meta.fields,
                SubmitSecretPrompt {
                    values: BTreeMap::from([
                        ("password".to_owned(), "pw".to_owned()),
                        ("extra".to_owned(), "nope".to_owned()),
                    ]),
                },
            )
            .is_err()
        );

        // Sweeping past prompt expiry marks it TimedOut and removes it from list_pending.
        broker.sweep(t0 + TimeDelta::seconds(65));
        assert!(
            broker
                .list_pending(t0 + TimeDelta::seconds(65), None)
                .is_empty()
        );
        let (expired_view, _, _) = broker
            .get("sec-1", t0 + TimeDelta::seconds(65), None)
            .unwrap();
        assert_eq!(expired_view.status, SecretPromptStatus::TimedOut);
    }

    #[tokio::test]
    async fn begin_decline_holds_waiters_until_finish_or_drop() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        broker
            .create(sample_create("sec-dec-1", None), t0, None)
            .unwrap();
        broker
            .detach(
                "sec-dec-1",
                DETACH_SETTLE_TIMEOUT,
                || t0,
                std::future::pending(),
            )
            .await
            .unwrap();

        let (view, meta, guard) = broker.begin_decline("sec-dec-1", t0, None).unwrap();
        assert_eq!(view.status, SecretPromptStatus::Declined);
        assert!(meta.detached);
        assert!(broker.list_pending(t0, None).is_empty());

        // Duplicate decline is rejected, and a racing local cancel does not overwrite Declined.
        assert!(broker.begin_decline("sec-dec-1", t0, None).is_err());
        let cancel_res = broker.cancel("sec-dec-1", false, t0, None).unwrap();
        assert_eq!(cancel_res.view.status, SecretPromptStatus::Declined);

        // Zero-timeout wait while `wake_pending` must not leak `Declined, woken: false`.
        let poll = broker
            .wait("sec-dec-1", 0, || t0, std::future::pending())
            .await
            .unwrap();
        assert_eq!(poll.status, SecretPromptStatus::Pending);
        assert!(!poll.woken);

        // Long-polling waiter stays parked until `guard.finish(true)` publishes `woken = true`.
        let broker_bg = broker.clone();
        let wait_task = tokio::spawn(async move {
            broker_bg
                .wait("sec-dec-1", 5, || t0, std::future::pending())
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!wait_task.is_finished());

        guard.finish(true);
        let resp = tokio::time::timeout(Duration::from_secs(1), wait_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, SecretPromptStatus::Declined);
        assert!(resp.woken);

        // Dropping the guard without calling `finish` still unblocks waiters with `woken = false`.
        broker
            .create(sample_create("sec-dec-2", None), t0, None)
            .unwrap();
        broker
            .detach(
                "sec-dec-2",
                DETACH_SETTLE_TIMEOUT,
                || t0,
                std::future::pending(),
            )
            .await
            .unwrap();
        let (_, _, drop_guard) = broker.begin_decline("sec-dec-2", t0, None).unwrap();
        let broker_bg2 = broker.clone();
        let wait_task2 = tokio::spawn(async move {
            broker_bg2
                .wait("sec-dec-2", 5, || t0, std::future::pending())
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!wait_task2.is_finished());

        drop(drop_guard);
        let resp2 = tokio::time::timeout(Duration::from_secs(1), wait_task2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp2.status, SecretPromptStatus::Declined);
        assert!(!resp2.woken);
    }

    #[tokio::test]
    async fn begin_submit_guards_against_concurrent_submit_decline_cancel_and_expiry() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();
        let mut notices = broker.subscribe();

        broker
            .create(sample_create("sec-sub-1", None), t0, None)
            .unwrap();
        let _ = notices.try_recv(); // Created

        let (meta, submit_guard) = broker.begin_submit("sec-sub-1", t0).unwrap();
        assert_eq!(meta.request_id, "sec-sub-1");

        // Concurrent double-submit and decline are rejected with 409 Conflict while in flight.
        assert_eq!(
            broker
                .begin_submit("sec-sub-1", t0)
                .err()
                .and_then(|e| e.code()),
            Some(board_proto::ErrorCode::VersionConflict)
        );
        assert_eq!(
            broker
                .begin_decline("sec-sub-1", t0, None)
                .err()
                .and_then(|e| e.code()),
            Some(board_proto::ErrorCode::VersionConflict)
        );

        // Racing UDS cancel (both answered_locally=false and true) leaves status Pending and
        // does not emit a Resolved notice.
        let cancel_res = broker.cancel("sec-sub-1", false, t0, None).unwrap();
        assert_eq!(cancel_res.view.status, SecretPromptStatus::Pending);
        let local_res = broker.cancel("sec-sub-1", true, t0, None).unwrap();
        assert_eq!(local_res.view.status, SecretPromptStatus::Pending);
        assert!(notices.try_recv().is_err());

        // Expiry sweep past expires_at (60s) does not cancel an in-flight delivery.
        broker.sweep(t0 + TimeDelta::seconds(65));
        let (still_pending, _, _) = broker
            .get("sec-sub-1", t0 + TimeDelta::seconds(65), None)
            .unwrap();
        assert_eq!(still_pending.status, SecretPromptStatus::Pending);

        // Long-polling waiter unblocks with Saved + woken=true when daemon delivery completes.
        let broker_bg = broker.clone();
        let wait_task = tokio::spawn(async move {
            broker_bg
                .wait("sec-sub-1", 5, || t0, std::future::pending())
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!wait_task.is_finished());

        let file_expires = t0 + TimeDelta::seconds(300);
        let (saved, _) = submit_guard
            .complete_daemon_delivery(
                "/tmp/sec-sub-1".to_owned(),
                file_expires,
                true,
                t0 + TimeDelta::seconds(65),
                None,
            )
            .unwrap();
        assert_eq!(saved.status, SecretPromptStatus::Saved);

        let resp = tokio::time::timeout(Duration::from_secs(1), wait_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, SecretPromptStatus::Saved);
        assert!(resp.delivered_by_daemon);
        assert!(resp.woken);
        assert_eq!(resp.file.as_deref(), Some("/tmp/sec-sub-1"));
        assert!(matches!(
            notices.try_recv(),
            Ok(SecretNotice::Resolved { ref request_id }) if request_id == "sec-sub-1"
        ));
    }

    #[tokio::test]
    async fn submit_guard_drop_rolls_back_and_allows_retry_cancel_or_expiry() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        // 1. Dropping the guard rolls back submit_in_flight so a retry or cancel succeeds.
        broker
            .create(sample_create("sec-sub-rb", None), t0, None)
            .unwrap();
        let (_, guard1) = broker.begin_submit("sec-sub-rb", t0).unwrap();
        assert!(broker.begin_submit("sec-sub-rb", t0).is_err());
        drop(guard1);

        let (_, guard2) = broker.begin_submit("sec-sub-rb", t0).unwrap();
        drop(guard2);

        let cancelled = broker.cancel("sec-sub-rb", false, t0, None).unwrap();
        assert_eq!(cancelled.view.status, SecretPromptStatus::Cancelled);

        // 2. If expiry passed while submit was in flight and the guard drops without completing,
        //    a parked waiter wakes immediately and observes TimedOut.
        broker
            .create(sample_create("sec-sub-exp", None), t0, None)
            .unwrap();
        let (_, exp_guard) = broker.begin_submit("sec-sub-exp", t0).unwrap();
        let clock = Arc::new(Mutex::new(t0));
        let broker_bg = broker.clone();
        let clock_bg = Arc::clone(&clock);
        let wait_task = tokio::spawn(async move {
            broker_bg
                .wait(
                    "sec-sub-exp",
                    5,
                    || *clock_bg.lock().unwrap(),
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!wait_task.is_finished());

        *clock.lock().unwrap() = t0 + TimeDelta::seconds(65);
        drop(exp_guard);

        let resp = tokio::time::timeout(Duration::from_secs(1), wait_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, SecretPromptStatus::TimedOut);
    }

    #[tokio::test]
    async fn submit_guard_direct_waiter_delivery_and_no_waiter_rollback() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        broker
            .create(sample_create("sec-sub-dir", None), t0, None)
            .unwrap();

        // No waiter connected: complete_direct_waiter_delivery returns Refused and rolls back
        // submit_in_flight so a subsequent submit can proceed once a waiter connects.
        let (_, guard1) = broker.begin_submit("sec-sub-dir", t0).unwrap();
        let err = guard1
            .complete_direct_waiter_delivery(
                BTreeMap::from([("password".to_owned(), "pw-1".to_owned())]),
                t0,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), Some(board_proto::ErrorCode::ClaimRefused));

        let broker_bg = broker.clone();
        let wait_task = tokio::spawn(async move {
            broker_bg
                .wait("sec-sub-dir", 5, || t0, std::future::pending())
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(broker.has_waiter("sec-sub-dir"));

        let (_, guard2) = broker.begin_submit("sec-sub-dir", t0).unwrap();
        let (view, _) = guard2
            .complete_direct_waiter_delivery(
                BTreeMap::from([("password".to_owned(), "pw-2".to_owned())]),
                t0,
                None,
            )
            .unwrap();
        assert_eq!(view.status, SecretPromptStatus::Saved);

        let resp = tokio::time::timeout(Duration::from_secs(1), wait_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, SecretPromptStatus::Saved);
        assert!(!resp.delivered_by_daemon);
        assert_eq!(
            resp.values,
            Some(BTreeMap::from([("password".to_owned(), "pw-2".to_owned())]))
        );
    }

    #[tokio::test]
    async fn detach_waits_for_in_flight_submit_completion_and_rollback() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        // 1. Detach racing an in-flight submit waits for completion and receives Saved instead
        //    of a premature Pending response.
        broker
            .create(sample_create("sec-det-sub-1", None), t0, None)
            .unwrap();
        let (meta, submit_guard) = broker.begin_submit("sec-det-sub-1", t0).unwrap();
        assert!(!meta.detached);

        let broker_bg = broker.clone();
        let detach_task = tokio::spawn(async move {
            broker_bg
                .detach(
                    "sec-det-sub-1",
                    Duration::from_secs(5),
                    || t0,
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!detach_task.is_finished());

        let file_expires = t0 + TimeDelta::seconds(300);
        submit_guard
            .complete_daemon_delivery(
                "/tmp/sec-det-sub-1".to_owned(),
                file_expires,
                false,
                t0 + TimeDelta::seconds(1),
                None,
            )
            .unwrap();

        let resp = tokio::time::timeout(Duration::from_secs(1), detach_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, SecretPromptStatus::Saved);
        assert!(resp.delivered_by_daemon);
        assert!(!resp.woken);
        assert_eq!(resp.file.as_deref(), Some("/tmp/sec-det-sub-1"));
        assert_eq!(resp.expires_at, Some(file_expires));

        // 2. If the in-flight submit rolls back (guard drop), detach unblocks with Pending and
        //    retains detached = true so any subsequent submit wakes the session.
        broker
            .create(sample_create("sec-det-sub-rb", None), t0, None)
            .unwrap();
        let (_, rb_guard) = broker.begin_submit("sec-det-sub-rb", t0).unwrap();

        let broker_bg2 = broker.clone();
        let detach_rb = tokio::spawn(async move {
            broker_bg2
                .detach(
                    "sec-det-sub-rb",
                    Duration::from_secs(5),
                    || t0,
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!detach_rb.is_finished());

        drop(rb_guard);
        let rb_resp = tokio::time::timeout(Duration::from_secs(1), detach_rb)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rb_resp.status, SecretPromptStatus::Pending);

        let (retry_meta, retry_guard) = broker.begin_submit("sec-det-sub-rb", t0).unwrap();
        assert!(retry_meta.detached);
        drop(retry_guard);

        // 3. If the prompt expired while submit was in flight and the guard drops, detach
        //    observes TimedOut immediately upon rollback.
        broker
            .create(sample_create("sec-det-sub-exp", None), t0, None)
            .unwrap();
        let (_, exp_guard) = broker.begin_submit("sec-det-sub-exp", t0).unwrap();
        let clock = Arc::new(Mutex::new(t0));
        let broker_bg3 = broker.clone();
        let clock_bg = Arc::clone(&clock);
        let detach_exp = tokio::spawn(async move {
            broker_bg3
                .detach(
                    "sec-det-sub-exp",
                    Duration::from_secs(5),
                    || *clock_bg.lock().unwrap(),
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!detach_exp.is_finished());

        *clock.lock().unwrap() = t0 + TimeDelta::seconds(65);
        drop(exp_guard);

        let exp_resp = tokio::time::timeout(Duration::from_secs(1), detach_exp)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exp_resp.status, SecretPromptStatus::TimedOut);

        // 4. Short settle_timeout returns Pending cleanly if submit remains in flight.
        broker
            .create(sample_create("sec-det-sub-to", None), t0, None)
            .unwrap();
        let (_meta_to, _to_guard) = broker.begin_submit("sec-det-sub-to", t0).unwrap();
        let to_resp = broker
            .detach(
                "sec-det-sub-to",
                Duration::from_millis(20),
                || t0,
                std::future::pending(),
            )
            .await
            .unwrap();
        assert_eq!(to_resp.status, SecretPromptStatus::Pending);
    }

    #[tokio::test]
    async fn detach_waits_for_in_flight_decline_wake_pending_and_respects_shutdown() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        // 1. Detach racing DeclineGuard waits until finish(true) records woken = true.
        broker
            .create(sample_create("sec-det-dec-1", None), t0, None)
            .unwrap();
        let (_, _, decline_guard) = broker.begin_decline("sec-det-dec-1", t0, None).unwrap();

        // Zero-timeout detach while wake_pending must not leak Declined(woken = false).
        let zero_resp = broker
            .detach(
                "sec-det-dec-1",
                Duration::ZERO,
                || t0,
                std::future::pending(),
            )
            .await
            .unwrap();
        assert_eq!(zero_resp.status, SecretPromptStatus::Pending);
        assert!(!zero_resp.woken);

        let broker_bg = broker.clone();
        let detach_task = tokio::spawn(async move {
            broker_bg
                .detach(
                    "sec-det-dec-1",
                    Duration::from_secs(5),
                    || t0,
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!detach_task.is_finished());

        decline_guard.finish(true);
        let resp = tokio::time::timeout(Duration::from_secs(1), detach_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status, SecretPromptStatus::Declined);
        assert!(resp.woken);

        // 2. Dropping DeclineGuard without calling finish unblocks detach with woken = false.
        broker
            .create(sample_create("sec-det-dec-drop", None), t0, None)
            .unwrap();
        let (_, _, drop_guard) = broker.begin_decline("sec-det-dec-drop", t0, None).unwrap();
        let broker_bg2 = broker.clone();
        let detach_drop = tokio::spawn(async move {
            broker_bg2
                .detach(
                    "sec-det-dec-drop",
                    Duration::from_secs(5),
                    || t0,
                    std::future::pending(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!detach_drop.is_finished());

        drop(drop_guard);
        let drop_resp = tokio::time::timeout(Duration::from_secs(1), detach_drop)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(drop_resp.status, SecretPromptStatus::Declined);
        assert!(!drop_resp.woken);

        // 3. Timed-out detach while wake_pending returns Pending without leaking Declined(woken=false).
        broker
            .create(sample_create("sec-det-dec-to", None), t0, None)
            .unwrap();
        let (_, _, _to_guard) = broker.begin_decline("sec-det-dec-to", t0, None).unwrap();
        let to_resp = broker
            .detach(
                "sec-det-dec-to",
                Duration::from_millis(20),
                || t0,
                std::future::pending(),
            )
            .await
            .unwrap();
        assert_eq!(to_resp.status, SecretPromptStatus::Pending);
        assert!(!to_resp.woken);

        // 4. Shutdown signal cancels a parked detach cleanly.
        broker
            .create(sample_create("sec-det-stop", None), t0, None)
            .unwrap();
        let (_, _stop_guard) = broker.begin_submit("sec-det-stop", t0).unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let broker_bg3 = broker.clone();
        let detach_stop = tokio::spawn(async move {
            broker_bg3
                .detach("sec-det-stop", Duration::from_secs(5), || t0, async move {
                    let _ = stop_rx.await;
                })
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!detach_stop.is_finished());

        let _ = stop_tx.send(());
        let stop_res = tokio::time::timeout(Duration::from_secs(1), detach_stop)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(stop_res, Err(Error::Internal(_))));
    }

    fn assert_single_resolved(notices: &mut broadcast::Receiver<SecretNotice>, expected_id: &str) {
        let notice = notices
            .try_recv()
            .unwrap_or_else(|e| panic!("expected Resolved({expected_id}), got {e:?}"));
        assert!(
            matches!(notice, SecretNotice::Resolved { ref request_id } if request_id == expected_id),
            "expected Resolved({expected_id}), got {notice:?}"
        );
        assert!(
            notices.try_recv().is_err(),
            "expected no extra notices after Resolved({expected_id})"
        );
    }

    #[test]
    fn sweep_resolved_notices_flush_on_create_early_returns() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();
        let t30 = t0 + TimeDelta::seconds(30);
        let t65 = t0 + TimeDelta::seconds(65);
        let t100 = t0 + TimeDelta::seconds(100);
        let mut notices = broker.subscribe();

        // 1. Idempotency hit flushes Resolved for an expired prompt without emitting Created.
        broker
            .create(sample_create("sec-exp-idem", None), t0, None)
            .unwrap();
        broker
            .create(sample_create("sec-live-idem", Some("idem-key")), t30, None)
            .unwrap();
        let _ = notices.try_recv();
        let _ = notices.try_recv();

        let hit = broker
            .create(sample_create("sec-new-idem", Some("idem-key")), t65, None)
            .unwrap();
        assert_eq!(hit.request_id, "sec-live-idem");
        assert_single_resolved(&mut notices, "sec-exp-idem");

        // 2. Duplicate request_id conflict (409) flushes Resolved for a newly expired prompt.
        let err = broker
            .create(sample_create("sec-live-idem", None), t100, None)
            .unwrap_err();
        assert_eq!(err.code(), Some(board_proto::ErrorCode::VersionConflict));
        assert_single_resolved(&mut notices, "sec-live-idem");
    }

    #[tokio::test]
    async fn sweep_resolved_notices_flush_on_begin_decline_cancel_and_detach_early_returns() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();
        let t30 = t0 + TimeDelta::seconds(30);
        let t65 = t0 + TimeDelta::seconds(65);
        let t100 = t0 + TimeDelta::seconds(100);
        let t165 = t0 + TimeDelta::seconds(165);
        let t230 = t0 + TimeDelta::seconds(230);
        let mut notices = broker.subscribe();

        // 1. begin_decline on a prompt that times out in that very sweep_locked call (409).
        broker
            .create(sample_create("sec-dec-self", None), t0, None)
            .unwrap();
        let _ = notices.try_recv();
        let err = broker
            .begin_decline("sec-dec-self", t65, None)
            .err()
            .expect("expired prompt decline must conflict");
        assert_eq!(err.code(), Some(board_proto::ErrorCode::VersionConflict));
        assert_single_resolved(&mut notices, "sec-dec-self");

        // 2. begin_decline 404 (not_found) flushes Resolved for another expired prompt.
        broker
            .create(sample_create("sec-dec-404", None), t30, None)
            .unwrap();
        let _ = notices.try_recv();
        let err = broker
            .begin_decline("sec-missing", t100, None)
            .err()
            .expect("missing prompt decline must return not_found");
        assert_eq!(err.code(), Some(board_proto::ErrorCode::NotFound));
        assert_single_resolved(&mut notices, "sec-dec-404");

        // 3. begin_decline 409 (submit_in_flight) flushes Resolved for another expired prompt.
        broker
            .create(sample_create("sec-dec-inflight-exp", None), t100, None)
            .unwrap();
        broker
            .create(
                sample_create("sec-dec-inflight-live", None),
                t100 + TimeDelta::seconds(30),
                None,
            )
            .unwrap();
        let _ = notices.try_recv();
        let _ = notices.try_recv();
        let (_meta, submit_guard) = broker
            .begin_submit("sec-dec-inflight-live", t100 + TimeDelta::seconds(30))
            .unwrap();
        let err = broker
            .begin_decline("sec-dec-inflight-live", t165, None)
            .err()
            .expect("in-flight submit decline must conflict");
        assert_eq!(err.code(), Some(board_proto::ErrorCode::VersionConflict));
        assert_single_resolved(&mut notices, "sec-dec-inflight-exp");
        drop(submit_guard);
        let _ = broker
            .cancel("sec-dec-inflight-live", false, t165, None)
            .unwrap();
        assert_single_resolved(&mut notices, "sec-dec-inflight-live");

        // 4. cancel 404 (not_found) flushes Resolved for an expired prompt.
        broker
            .create(sample_create("sec-can-404", None), t165, None)
            .unwrap();
        let _ = notices.try_recv();
        let err = broker.cancel("sec-missing", false, t230, None).unwrap_err();
        assert_eq!(err.code(), Some(board_proto::ErrorCode::NotFound));
        assert_single_resolved(&mut notices, "sec-can-404");

        // 5. detach 404 (not_found) flushes Resolved for an expired prompt.
        broker
            .create(sample_create("sec-det-404", None), t230, None)
            .unwrap();
        let _ = notices.try_recv();
        let err = broker
            .detach(
                "sec-missing",
                DETACH_SETTLE_TIMEOUT,
                || t230 + TimeDelta::seconds(65),
                std::future::pending(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(board_proto::ErrorCode::NotFound));
        assert_single_resolved(&mut notices, "sec-det-404");
    }

    #[test]
    fn has_request_tracks_active_and_tombstone_prompts_until_eviction_or_restart() {
        let broker = SecretBroker::new();
        let t0: Timestamp = "2026-12-26T00:00:00Z".parse().unwrap();

        assert!(!broker.has_request("sec-track-1"));
        broker
            .create(sample_create("sec-track-1", None), t0, None)
            .unwrap();
        assert!(broker.has_request("sec-track-1"));

        // Remains tracked during the terminal tombstone window so sweep_once does not race
        // against concurrent submit/decline/cancel/timeout SQLite resolution.
        broker.sweep(t0 + TimeDelta::seconds(65));
        assert!(broker.has_request("sec-track-1"));

        // Once the tombstone expires past TOMBSTONE_KEEP_SECS, it is evicted.
        broker.sweep(t0 + TimeDelta::seconds(65 + TOMBSTONE_KEEP_SECS));
        assert!(!broker.has_request("sec-track-1"));

        // A fresh broker (simulated server restart) knows none of the prior requests.
        broker
            .create(sample_create("sec-track-2", None), t0, None)
            .unwrap();
        assert!(broker.has_request("sec-track-2"));
        let restarted = SecretBroker::new();
        assert!(!restarted.has_request("sec-track-2"));
    }
}
