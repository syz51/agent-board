//! Additive `/v1` wire types and shared boundary validation for ephemeral `request_secret`
//! prompts (`secrets-v1`).
//!
//! Secret bytes are NEVER persisted in SQLite, event logs, or transcripts. All structs that
//! carry transient secret values implement redacted `Debug` formatting so secrets cannot
//! reach logs or panic messages.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{AgentId, DeviceName, TaskId, Timestamp};

/// Longest human-facing secret prompt label, in characters.
pub const SECRET_LABEL_CHARS_MAX: usize = 120;
/// Longest human-facing reason shown on a secret prompt card, in characters.
pub const SECRET_REASON_CHARS_MAX: usize = 1_000;
/// Maximum number of masked fields on a single secret prompt (matches `agent-desktop`).
pub const SECRET_FIELDS_MAX: usize = 8;
/// Longest field key name (`[A-Za-z0-9_.-]`), in characters.
pub const SECRET_FIELD_NAME_CHARS_MAX: usize = 64;
/// Longest human-facing label for a single field, in characters.
pub const SECRET_FIELD_LABEL_CHARS_MAX: usize = 120;
/// Longest validated `http://` or `https://` sign-in URL, in characters.
pub const SECRET_URL_CHARS_MAX: usize = 2_048;
/// Longest `sudo_scope` (`user@host`), in characters.
pub const SECRET_SUDO_SCOPE_CHARS_MAX: usize = 128;
/// Longest caller-supplied `idempotency_key`, in characters.
pub const SECRET_IDEMPOTENCY_KEY_CHARS_MAX: usize = 128;
/// Longest secret `request_id` token, in characters.
pub const SECRET_REQUEST_ID_CHARS_MAX: usize = 64;
/// Longest sanitized local vault `<session>` directory token, in characters.
pub const SECRET_SESSION_CHARS_MAX: usize = 160;
/// Longest secret value for a single field, in UTF-8 bytes.
pub const SECRET_VALUE_BYTES_MAX: usize = 16_384;
/// Default vault file TTL in seconds for ordinary secrets (15 minutes).
pub const SECRET_TTL_SECS_DEFAULT: u64 = 900;
/// Default vault file TTL in seconds when `sudo_scope` is set (24 hours).
pub const SECRET_SUDO_TTL_SECS_DEFAULT: u64 = 86_400;
/// Maximum allowed vault file TTL in seconds (24 hours).
pub const SECRET_TTL_SECS_MAX: u64 = 86_400;
/// Default prompt card expiry window in seconds (15 minutes).
pub const SECRET_PROMPT_TTL_SECS_DEFAULT: u64 = 900;
/// Minimum prompt card expiry window in seconds.
pub const SECRET_PROMPT_TTL_SECS_MIN: u64 = 30;
/// Default long-poll wait in seconds for `GET /v1/secrets/{id}/wait`.
pub const SECRET_WAIT_SECS_DEFAULT: u64 = 25;
/// Maximum long-poll wait in seconds for `GET /v1/secrets/{id}/wait`.
pub const SECRET_WAIT_SECS_MAX: u64 = 30;
/// Maximum delayed Telegram notification grace in seconds when local macOS UDS is also active.
pub const SECRET_TELEGRAM_DELAY_SECS_MAX: u64 = 60;
/// Default synchronous wait before detaching `request_secret` and returning `pending` (45s).
pub const SECRET_SYNC_WAIT_SECS_DEFAULT: u64 = 45;

/// Delivery mode for `request_secret` (`"file"` today; `"ref"` reserved for future use).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretDelivery {
    #[default]
    File,
    Ref,
    #[serde(other)]
    Unknown,
}

/// Lifecycle state of an ephemeral secret prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretPromptStatus {
    Pending,
    Saved,
    Declined,
    TimedOut,
    Cancelled,
    #[serde(other)]
    Unknown,
}

/// One single-line masked input field on a secret prompt card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretFieldSpec {
    pub name: String,
    pub label: String,
    #[serde(default)]
    pub optional: bool,
}

/// `POST /v1/secrets`: opens an in-memory time-bounded secret prompt card on the board server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSecretPrompt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub device: DeviceName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    pub session: String,
    pub label: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<SecretFieldSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sudo_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_ttl_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_telegram_after_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub park_task_on_detach: bool,
}

/// Metadata-only view of an ephemeral secret prompt (`GET /v1/secrets`, `GET /v1/secrets/{id}`).
/// Never carries plaintext secret values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretPromptView {
    pub request_id: String,
    pub device: DeviceName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    pub label: String,
    pub reason: String,
    #[serde(default)]
    pub fields: Vec<SecretFieldSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sudo_scope: Option<String>,
    #[serde(default = "default_ttl_secs")]
    pub ttl_secs: u64,
    pub status: SecretPromptStatus,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
}

fn default_ttl_secs() -> u64 {
    SECRET_TTL_SECS_DEFAULT
}

/// `POST /v1/secrets/{id}/submit`: user-only secret submission from the Tailscale Web UI card.
/// Values are forwarded directly to the target host over Tailscale and zeroized immediately;
/// never stored in SQLite or logged.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitSecretPrompt {
    pub values: BTreeMap<String, String>,
}

impl fmt::Debug for SubmitSecretPrompt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubmitSecretPrompt")
            .field("fields", &self.values.keys().collect::<Vec<_>>())
            .field("values", &"[REDACTED]")
            .finish()
    }
}

/// `POST /v1/secrets/{id}/cancel`: cancels an open secret prompt (for example after the user
/// answered the local native macOS card).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelSecretPrompt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub answered_locally: bool,
}

/// Response to `GET /v1/secrets/{id}/wait` and `POST /v1/secrets/{id}/detach`.
///
/// When `delivered_by_daemon` is `true`, `values` is always `None` and the target host's
/// `board watch` daemon has already written the `0600` file at `file`. When `board watch` is
/// offline, `values` carries the one-shot in-memory payload so `board mcp` can write the
/// `0600` file locally, and is cleared on read.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretWaitResponse {
    pub request_id: String,
    pub status: SecretPromptStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    #[serde(default)]
    pub delivered_by_daemon: bool,
    #[serde(default)]
    pub woken: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parked_task: Option<TaskId>,
}

impl fmt::Debug for SecretWaitResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretWaitResponse")
            .field("request_id", &self.request_id)
            .field("status", &self.status)
            .field("file", &self.file)
            .field("expires_at", &self.expires_at)
            .field("delivered_by_daemon", &self.delivered_by_daemon)
            .field("woken", &self.woken)
            .field("values", &self.values.as_ref().map(|_| "[REDACTED]"))
            .field("parked_task", &self.parked_task)
            .finish()
    }
}

/// Validates a secret field name: 1..=64 ASCII chars of `[A-Za-z0-9_.-]`, not `.` or `..`.
pub fn validate_secret_field_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > SECRET_FIELD_NAME_CHARS_MAX {
        return Err(format!(
            "field name must be 1-{SECRET_FIELD_NAME_CHARS_MAX} characters"
        ));
    }
    if trimmed == "." || trimmed == ".." {
        return Err("field name must not be `.` or `..`".to_owned());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Err("field name may use only ASCII letters, digits, `_`, `.`, and `-`".to_owned());
    }
    Ok(trimmed.to_owned())
}

/// Validates optional `fields` array (0..=8 entries, unique field names, non-empty labels).
pub fn validate_secret_fields(fields: &[SecretFieldSpec]) -> Result<Vec<SecretFieldSpec>, String> {
    if fields.len() > SECRET_FIELDS_MAX {
        return Err(format!(
            "fields has {} entries; the limit is {SECRET_FIELDS_MAX}",
            fields.len()
        ));
    }
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        let name = validate_secret_field_name(&field.name)?;
        if !seen.insert(name.clone()) {
            return Err(format!("duplicate field name {name:?}"));
        }
        let label = field.label.trim();
        if label.is_empty() {
            return Err(format!("field {name:?} requires a non-empty label"));
        }
        if label.chars().count() > SECRET_FIELD_LABEL_CHARS_MAX {
            return Err(format!(
                "field {name:?} label exceeds {SECRET_FIELD_LABEL_CHARS_MAX} characters"
            ));
        }
        if label.chars().any(char::is_control) {
            return Err(format!(
                "field {name:?} label must not contain control characters"
            ));
        }
        out.push(SecretFieldSpec {
            name,
            label: label.to_owned(),
            optional: field.optional,
        });
    }
    Ok(out)
}

/// Validates an optional sign-in URL strictly as `http://` or `https://` with a non-empty host
/// and at most [`SECRET_URL_CHARS_MAX`] characters.
pub fn validate_secret_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("url must not be empty".to_owned());
    }
    if trimmed.chars().count() > SECRET_URL_CHARS_MAX {
        return Err(format!("url exceeds {SECRET_URL_CHARS_MAX} characters"));
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("url must not contain whitespace or control characters".to_owned());
    }
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .ok_or_else(|| "url must start with http:// or https://".to_owned())?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or("");
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else {
        host_port.split(':').next().unwrap_or("")
    };
    if host.is_empty() {
        return Err("url must include a non-empty host".to_owned());
    }
    Ok(trimmed.to_owned())
}

/// Validates `sudo_scope` as `user@host` with non-empty user and host parts and no whitespace
/// or control characters.
pub fn validate_sudo_scope(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > SECRET_SUDO_SCOPE_CHARS_MAX {
        return Err(format!(
            "sudo_scope must be 1-{SECRET_SUDO_SCOPE_CHARS_MAX} characters in user@host form"
        ));
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("sudo_scope must not contain whitespace or control characters".to_owned());
    }
    let Some((user, host)) = trimmed.split_once('@') else {
        return Err("sudo_scope must have the form user@host".to_owned());
    };
    if user.is_empty() || host.is_empty() || host.contains('@') {
        return Err("sudo_scope must have the form user@host".to_owned());
    }
    if !user
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b':'))
    {
        return Err("sudo_scope contains invalid characters".to_owned());
    }
    Ok(trimmed.to_owned())
}

/// Validates a path-safe secret `request_id` (`1..=64` chars of `[A-Za-z0-9_.-]`, no `..`).
pub fn validate_secret_request_id(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > SECRET_REQUEST_ID_CHARS_MAX {
        return Err(format!(
            "request_id must be 1-{SECRET_REQUEST_ID_CHARS_MAX} characters"
        ));
    }
    if trimmed == "." || trimmed == ".." || trimmed.contains("..") {
        return Err("request_id must not contain `..`".to_owned());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Err("request_id may use only ASCII letters, digits, `_`, `.`, and `-`".to_owned());
    }
    Ok(trimmed.to_owned())
}

/// Validates a path-safe local vault `<session>` token (`1..=160` chars of `[A-Za-z0-9_.-]`,
/// no `..`).
pub fn validate_secret_session(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > SECRET_SESSION_CHARS_MAX {
        return Err(format!(
            "session must be 1-{SECRET_SESSION_CHARS_MAX} characters"
        ));
    }
    if trimmed == "." || trimmed == ".." || trimmed.contains("..") {
        return Err("session must not contain `..`".to_owned());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Err("session may use only ASCII letters, digits, `_`, `.`, and `-`".to_owned());
    }
    Ok(trimmed.to_owned())
}

/// Maps an arbitrary agent/session identifier into a deterministic, path-safe `<session>`
/// directory token (`[A-Za-z0-9_.-]`, `<= 160` chars, never `.` or `..`).
pub fn sanitize_secret_session(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(SECRET_SESSION_CHARS_MAX));
    for ch in raw.chars() {
        if out.len() >= SECRET_SESSION_CHARS_MAX {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "default".to_owned()
    } else {
        trimmed.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_validation_rules_hold() {
        assert_eq!(
            validate_secret_url("https://example.com/tokens?a=1").unwrap(),
            "https://example.com/tokens?a=1"
        );
        assert_eq!(
            validate_secret_url("http://localhost:8080/login").unwrap(),
            "http://localhost:8080/login"
        );
        assert!(validate_secret_url("javascript:alert(1)").is_err());
        assert!(validate_secret_url("file:///etc/passwd").is_err());
        assert!(validate_secret_url("https://").is_err());
        assert!(validate_secret_url("https://example.com/a b").is_err());

        assert_eq!(
            validate_sudo_scope("alice@laptop-a").unwrap(),
            "alice@laptop-a"
        );
        assert!(validate_sudo_scope("alice").is_err());
        assert!(validate_sudo_scope("@host").is_err());
        assert!(validate_sudo_scope("user@").is_err());
        assert!(validate_sudo_scope("user@a@b").is_err());
        assert!(validate_sudo_scope("user host@box").is_err());

        assert_eq!(sanitize_secret_session("t3:thread-123"), "t3_thread-123");
        assert_eq!(sanitize_secret_session("../etc/passwd"), "etc_passwd");
        assert_eq!(sanitize_secret_session("..."), "default");

        let submit = SubmitSecretPrompt {
            values: BTreeMap::from([("password".to_owned(), "super-secret-value".to_owned())]),
        };
        let dbg = format!("{submit:?}");
        assert!(!dbg.contains("super-secret-value"));
        assert!(dbg.contains("[REDACTED]"));
    }
}
