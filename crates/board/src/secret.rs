//! Layer-3-agnostic `request_secret`: local `0700`/`0600` ephemeral file vault, `agent-desktop`
//! UDS native macOS card client, Tailscale Web fallback client, 45s detach, and
//! [`InteractiveHost::wake`] resume delivery.
//!
//! Secret bytes are NEVER returned to the caller, NEVER written to `board-server` SQLite, and NEVER
//! logged. Files are written atomically with mode `0600` under
//! `~/.local/state/agent-board/secrets/<session>/<id>` (or `$BOARD_SECRET_DIR`) and zeroized +
//! unlinked on TTL expiry or session end.

use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::{
    DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use board_proto::{
    AgentId, CancelSecretPrompt, CreateSecretPrompt, DeviceName, SECRET_IDEMPOTENCY_KEY_CHARS_MAX,
    SECRET_LABEL_CHARS_MAX, SECRET_REASON_CHARS_MAX, SECRET_SUDO_TTL_SECS_DEFAULT,
    SECRET_SYNC_WAIT_SECS_DEFAULT, SECRET_TTL_SECS_DEFAULT, SECRET_TTL_SECS_MAX,
    SECRET_WAIT_SECS_DEFAULT, SecretDelivery, SecretFieldSpec, SecretPromptStatus, TaskId,
    Timestamp, sanitize_secret_session, validate_secret_fields, validate_secret_request_id,
    validate_secret_session, validate_secret_url, validate_sudo_scope,
};
use chrono::{TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::sync::{Notify, oneshot};
use zeroize::Zeroize as _;

use crate::client::Client;
use crate::config::Config;
use crate::interactive_host::{InteractiveHost, resolve_local_host};

/// Environment variable overriding the local ephemeral secret vault directory (tests/custom).
pub const SECRET_DIR_ENV: &str = "BOARD_SECRET_DIR";
/// Environment variable overriding the `agent-desktop` UDS socket path (matches `agent-desktop`).
pub const DESKTOP_SOCKET_ENV: &str = "DESKTOP_SOCKET";
/// Environment variable set by `orcad` (`orca serve`) when serving interactive Orca clients
/// remotely from a headless/separate host.
pub const ORCA_SERVE_RUNTIME_ENV: &str = "ORCA_SERVE_RUNTIME";
/// Minimum remaining lifetime required before reusing an existing cached secret file.
const REUSE_MIN_MARGIN_SECS: i64 = 5;
/// Grace window before Telegram pings when a local native macOS card is already open.
const LOCAL_UDS_TELEGRAM_DELAY_SECS: u64 = 15;
/// Brief probe window to detect immediate `desktopd` refusal / `--headless` `backend_error`
/// before opening the Web fallback card.
const UDS_FAST_PROBE_MS: u64 = 150;
/// Grace window before `sweep_expired` purges a secret file lacking a `.meta.json` sidecar,
/// preventing a concurrent `write_secret` from having its newly written secret deleted before
/// its metadata rename lands.
const ORPHAN_GRACE_SECS: i64 = 5;
/// Exact note text returned when `request_secret` detaches after the synchronous wait window
/// in an interactive session that can be woken automatically.
pub const PENDING_DETACH_NOTE: &str =
    "Secret card is still open. End your turn now; you will be woken automatically when answered.";

/// Formats detached guidance when `request_secret` parked a managed worker's task as `blocked`.
pub fn format_detached_parked_note(task_id: &TaskId, request_id: &str) -> String {
    format!(
        "Secret card is still open and {task_id} has been parked as blocked waiting on secret \
         request {request_id}. End your turn now without retrying request_secret; once answered, \
         the secret file will be saved and {task_id} will be unblocked for dispatch."
    )
}

/// Formats detached guidance for a managed worker when no task could be auto-parked by the
/// server (for example before claiming a task or against an older server).
pub fn format_detached_managed_unparked_note(request_id: &str) -> String {
    format!(
        "Secret card is still open. In a managed ACP run, ending your turn terminates this \
         process with no live session to wake; park any doing task as blocked waiting on secret \
         request {request_id} before ending your turn so housekeeping does not re-dispatch it."
    )
}

/// Zeroizes every string value in `values` and clears the map.
pub fn zeroize_values(values: &mut BTreeMap<String, String>) {
    for val in values.values_mut() {
        val.zeroize();
    }
    values.clear();
}

struct ZeroizeValuesGuard<'a>(&'a mut BTreeMap<String, String>);

impl Drop for ZeroizeValuesGuard<'_> {
    fn drop(&mut self) {
        zeroize_values(self.0);
    }
}

/// Non-secret metadata stored beside each `0600` secret file (`<id>.meta.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretFileMeta {
    pub request_id: String,
    pub session: String,
    pub label: String,
    pub expires_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sudo_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub created_at: Timestamp,
}

/// Result of saving or reusing an ephemeral `0600` secret file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedSecret {
    pub request_id: String,
    pub file: PathBuf,
    pub expires_at: Timestamp,
}

/// Local `0700`/`0600` ephemeral secret vault rooted at `~/.local/state/agent-board/secrets`
/// (or `$BOARD_SECRET_DIR`).
#[derive(Debug, Clone)]
pub struct SecretVault {
    root: PathBuf,
}

impl SecretVault {
    pub fn at(root: PathBuf) -> Self {
        Self { root }
    }

    /// Resolves `$BOARD_SECRET_DIR`, else `~/.local/state/agent-board/secrets`.
    pub fn from_env() -> Result<Self> {
        if let Some(dir) = std::env::var_os(SECRET_DIR_ENV).filter(|v| !v.is_empty()) {
            return Ok(Self::at(PathBuf::from(dir)));
        }
        let home = dirs::home_dir().context("no home directory; set BOARD_SECRET_DIR")?;
        Ok(Self::at(home.join(".local/state/agent-board/secrets")))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Ensures `dir` exists as a real directory (not a symlink) with mode `0700`.
    fn ensure_0700_dir(dir: &Path) -> Result<()> {
        if let Ok(meta) = fs::symlink_metadata(dir) {
            if !meta.file_type().is_dir() {
                bail!("secret vault path {} is not a directory", dir.display());
            }
        } else {
            let mut builder = DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            builder.mode(0o700);
            builder
                .create(dir)
                .with_context(|| format!("creating secret vault dir {}", dir.display()))?;
        }
        #[cfg(unix)]
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("setting 0700 on {}", dir.display()))?;
        Ok(())
    }

    fn session_dir(&self, session: &str) -> Result<PathBuf> {
        let session = validate_secret_session(session).map_err(anyhow::Error::msg)?;
        Ok(self.root.join(session))
    }

    /// Atomically writes a secret value map to `<root>/<session>/<request_id>` with mode `0600`
    /// and a non-secret `<request_id>.meta.json` sidecar, zeroizing all temporary buffers.
    ///
    /// - When `fields_count <= 1`, writes the single raw secret value directly so callers can
    ///   pipe `< "$file"` into `sudo -S`, `gh auth login --with-token`, etc.
    /// - When `fields_count > 1`, writes a compact JSON object mapping field name to value.
    #[allow(clippy::too_many_arguments)]
    pub fn write_secret(
        &self,
        session: &str,
        request_id: &str,
        label: &str,
        fields_count: usize,
        values: &mut BTreeMap<String, String>,
        ttl_secs: u64,
        sudo_scope: Option<String>,
        idempotency_key: Option<String>,
        now: Timestamp,
    ) -> Result<SavedSecret> {
        let values_guard = ZeroizeValuesGuard(values);
        let session = validate_secret_session(session).map_err(anyhow::Error::msg)?;
        let request_id = validate_secret_request_id(request_id).map_err(anyhow::Error::msg)?;
        Self::ensure_0700_dir(&self.root)?;
        let dir = self.root.join(&session);
        Self::ensure_0700_dir(&dir)?;

        let mut payload: Vec<u8> = if fields_count <= 1 {
            if let Some(raw) = values_guard
                .0
                .get("value")
                .or_else(|| values_guard.0.values().next())
            {
                raw.as_bytes().to_vec()
            } else {
                Vec::new()
            }
        } else {
            serde_json::to_vec(&*values_guard.0).context("serializing multi-field secret")?
        };
        drop(values_guard);

        let target = dir.join(&request_id);
        let write_res = atomic_write_0600(&dir, &target, &payload);
        payload.zeroize();
        write_res?;

        let expires_at = now + TimeDelta::seconds(ttl_secs as i64);
        let meta = SecretFileMeta {
            request_id: request_id.clone(),
            session,
            label: label.to_owned(),
            expires_at,
            sudo_scope,
            idempotency_key,
            created_at: now,
        };
        let meta_bytes = serde_json::to_vec(&meta).context("serializing secret metadata")?;
        let meta_path = dir.join(format!("{request_id}.meta.json"));
        if let Err(err) = atomic_write_0600(&dir, &meta_path, &meta_bytes) {
            let _ = zeroize_and_unlink(&target);
            return Err(err);
        }
        Ok(SavedSecret {
            request_id,
            file: target,
            expires_at,
        })
    }

    /// Finds an existing unexpired `0600` regular secret file for `(session, request_id)`.
    pub fn find_by_request_id(
        &self,
        session: &str,
        request_id: &str,
        now: Timestamp,
    ) -> Option<SavedSecret> {
        let dir = self.session_dir(session).ok()?;
        let req_id = validate_secret_request_id(request_id).ok()?;
        let meta_path = dir.join(format!("{req_id}.meta.json"));
        let raw = fs::read(&meta_path).ok()?;
        let meta = serde_json::from_slice::<SecretFileMeta>(&raw).ok()?;
        if meta.expires_at <= now {
            return None;
        }
        let secret_path = dir.join(&req_id);
        if !is_verified_0600_file(&secret_path) {
            return None;
        }
        Some(SavedSecret {
            request_id: meta.request_id,
            file: secret_path,
            expires_at: meta.expires_at,
        })
    }

    /// Finds an existing unexpired `0600` regular secret file for `(session, idempotency_key)`.
    pub fn find_reusable_by_idempotency(
        &self,
        session: &str,
        idempotency_key: &str,
        now: Timestamp,
    ) -> Option<SavedSecret> {
        self.find_reusable(session, now, |m| {
            m.idempotency_key.as_deref() == Some(idempotency_key)
        })
    }

    /// Finds an existing unexpired `0600` regular secret file for `(session, sudo_scope)`.
    pub fn find_reusable_by_sudo_scope(
        &self,
        session: &str,
        sudo_scope: &str,
        now: Timestamp,
    ) -> Option<SavedSecret> {
        self.find_reusable(session, now, |m| {
            m.sudo_scope.as_deref() == Some(sudo_scope)
        })
    }

    fn find_reusable(
        &self,
        session: &str,
        now: Timestamp,
        predicate: impl Fn(&SecretFileMeta) -> bool,
    ) -> Option<SavedSecret> {
        let dir = self.session_dir(session).ok()?;
        let entries = fs::read_dir(&dir).ok()?;
        let min_expiry = now + TimeDelta::seconds(REUSE_MIN_MARGIN_SECS);
        let mut best: Option<SavedSecret> = None;

        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(req_id) = name.strip_suffix(".meta.json") else {
                continue;
            };
            let Ok(raw) = fs::read(&path) else {
                continue;
            };
            let Ok(meta) = serde_json::from_slice::<SecretFileMeta>(&raw) else {
                continue;
            };
            if meta.expires_at <= min_expiry || !predicate(&meta) {
                continue;
            }
            let secret_path = dir.join(req_id);
            if !is_verified_0600_file(&secret_path) {
                continue;
            }
            let candidate = SavedSecret {
                request_id: meta.request_id,
                file: secret_path,
                expires_at: meta.expires_at,
            };
            if best
                .as_ref()
                .is_none_or(|b| candidate.expires_at > b.expires_at)
            {
                best = Some(candidate);
            }
        }
        best
    }

    /// Zeroizes and unlinks every expired secret file across all session subdirectories, and
    /// removes any empty session directories. Returns the number of secret files purged.
    pub fn sweep_expired(&self, now: Timestamp) -> usize {
        let Ok(sessions) = fs::read_dir(&self.root) else {
            return 0;
        };
        let mut purged = 0usize;
        for session_entry in sessions.flatten() {
            let session_path = session_entry.path();
            let Ok(smeta) = fs::symlink_metadata(&session_path) else {
                continue;
            };
            if !smeta.file_type().is_dir() {
                continue;
            }
            let Ok(files) = fs::read_dir(&session_path) else {
                continue;
            };
            let mut has_live = false;
            for file_entry in files.flatten() {
                let path = file_entry.path();
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if let Some(req_id) = name.strip_suffix(".meta.json") {
                    let expired = match fs::read(&path)
                        .ok()
                        .and_then(|raw| serde_json::from_slice::<SecretFileMeta>(&raw).ok())
                    {
                        Some(meta) => meta.expires_at <= now,
                        None => true,
                    };
                    let secret_path = session_path.join(req_id);
                    if expired {
                        if zeroize_and_unlink(&secret_path).unwrap_or(false) {
                            purged += 1;
                        }
                        let _ = fs::remove_file(&path);
                    } else if is_verified_0600_file(&secret_path) {
                        has_live = true;
                    } else {
                        let _ = fs::remove_file(&path);
                    }
                } else if !name.ends_with(".tmp") {
                    let meta_path = session_path.join(format!("{name}.meta.json"));
                    if !meta_path.exists() {
                        if is_recent_orphan(&path, now) {
                            has_live = true;
                        } else if zeroize_and_unlink(&path).unwrap_or(false) {
                            // Stale orphan secret file without metadata: zeroize and unlink.
                            purged += 1;
                        }
                    }
                }
            }
            if !has_live {
                let _ = fs::remove_dir(&session_path);
            }
        }
        purged
    }

    /// Zeroizes and unlinks every secret file belonging to `session` (called on `SessionEnd`).
    /// Returns the number of secret files removed.
    pub fn clear_session(&self, session: &str) -> usize {
        let Ok(dir) = self.session_dir(session) else {
            return 0;
        };
        let Ok(smeta) = fs::symlink_metadata(&dir) else {
            return 0;
        };
        if !smeta.file_type().is_dir() {
            return 0;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            return 0;
        };
        let mut removed = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            let is_meta = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".meta.json"));
            if is_meta {
                let _ = fs::remove_file(&path);
            } else if zeroize_and_unlink(&path).unwrap_or(false) {
                removed += 1;
            }
        }
        let _ = fs::remove_dir(&dir);
        removed
    }
}

/// Atomically creates a `0600` temp file in `dir`, writes `bytes`, syncs, and renames to `target`.
fn atomic_write_0600(dir: &Path, target: &Path, bytes: &[u8]) -> Result<()> {
    let suffix = random_hex_12();
    let tmp_name = format!(
        ".{}.{suffix}.tmp",
        target
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("secret")
    );
    let tmp_path = dir.join(tmp_name);
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut file = opts
        .open(&tmp_path)
        .with_context(|| format!("creating temp secret file {}", tmp_path.display()))?;
    if let Err(err) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = zeroize_and_unlink(&tmp_path);
        return Err(err).with_context(|| format!("writing secret file {}", target.display()));
    }
    drop(file);
    #[cfg(unix)]
    fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))
        .with_context(|| format!("setting 0600 on {}", tmp_path.display()))?;
    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = zeroize_and_unlink(&tmp_path);
        return Err(err).with_context(|| format!("renaming secret file to {}", target.display()));
    }
    Ok(())
}

/// Overwrites a regular file with zero bytes, syncs, and unlinks it. Never follows symlinks.
/// Returns `Ok(true)` if a regular file existed and was zeroized + removed.
pub fn zeroize_and_unlink(path: &Path) -> Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    if !meta.file_type().is_file() {
        let _ = fs::remove_file(path);
        return Ok(false);
    }
    let len = meta.len();
    if len > 0
        && let Ok(mut file) = OpenOptions::new().write(true).open(path)
    {
        let zeros = [0u8; 4096];
        let mut remaining = len;
        while remaining > 0 {
            let chunk = (remaining as usize).min(zeros.len());
            if file.write_all(&zeros[..chunk]).is_err() {
                break;
            }
            remaining -= chunk as u64;
        }
        let _ = file.sync_all();
    }
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn is_recent_orphan(path: &Path, now: Timestamp) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.file_type().is_file() {
        return false;
    }
    let Ok(mtime) = meta.modified() else {
        return false;
    };
    now - Timestamp::from(mtime) < TimeDelta::seconds(ORPHAN_GRACE_SECS)
}

fn is_verified_0600_file(path: &Path) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.file_type().is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        if meta.mode() & 0o777 != 0o600 {
            return false;
        }
    }
    true
}

fn random_hex_12() -> String {
    let mut bytes = [0u8; 12];
    rand::fill(&mut bytes);
    let mut out = String::with_capacity(24);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Resolves the `agent-desktop` UDS socket path (`$DESKTOP_SOCKET`, macOS default, or Linux
/// XDG runtime/state defaults matching `desktopd`).
pub fn default_desktop_socket_path() -> Option<PathBuf> {
    resolve_desktop_socket_path(|k| std::env::var_os(k), dirs::home_dir(), |p| p.exists())
}

/// Pure, testable socket path resolver backing [`default_desktop_socket_path`].
pub fn resolve_desktop_socket_path(
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
    home: Option<PathBuf>,
    exists: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    if let Some(raw) = env(DESKTOP_SOCKET_ENV).filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(raw));
    }
    #[cfg(target_os = "macos")]
    {
        let _ = exists;
        home.map(|h| h.join("Library/Application Support/agent-desktop/desktopd.sock"))
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let mut candidates = Vec::new();
        if let Some(runtime_dir) = env("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
            candidates.push(PathBuf::from(runtime_dir).join("agent-desktop/desktopd.sock"));
        }
        if let Some(state_dir) = env("DESKTOP_STATE_DIR").filter(|v| !v.is_empty()) {
            candidates.push(PathBuf::from(state_dir).join("desktopd.sock"));
        }
        if let Some(xdg_state) = env("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
            candidates.push(PathBuf::from(xdg_state).join("agent-desktop/desktopd.sock"));
        }
        if let Some(h) = home {
            candidates.push(h.join(".local/state/agent-desktop/desktopd.sock"));
        }
        candidates
            .iter()
            .find(|p| exists(p))
            .cloned()
            .or_else(|| candidates.into_iter().next())
    }
    #[cfg(not(unix))]
    {
        let _ = (home, exists);
        None
    }
}

/// Maximum `agent_id` length accepted by `agent-desktop`'s `request_secret_prompt`.
const DESKTOP_AGENT_ID_CHARS_MAX: usize = 128;

/// Detects whether this process runs under a remotely-served Orca host (`ORCA_SERVE_RUNTIME`
/// non-empty, e.g. `"orcad"`), where the user's Orca UI may live on another Mac or mobile device.
pub fn detect_remote_serve_runtime() -> Option<String> {
    std::env::var(ORCA_SERVE_RUNTIME_ENV)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn sanitize_desktop_agent_id(raw: &str) -> Option<String> {
    let clean: String = raw
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(DESKTOP_AGENT_ID_CHARS_MAX)
        .collect();
    let trimmed = clean.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn sanitize_desktop_reason(raw: &str) -> String {
    let normalized = raw.replace("\r\n", "\n").replace('\r', "\n");
    let clean: String = normalized
        .chars()
        .filter_map(|c| match c {
            '\t' => Some(' '),
            '\n' => Some('\n'),
            c if c.is_control() => None,
            c => Some(c),
        })
        .collect();
    let trimmed = clean.trim();
    if trimmed.is_empty() {
        "Secret requested".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Computes the non-empty `agent_id` required by `agent-desktop`'s `request_secret_prompt` RPC.
///
/// `desktop-proto::RequestSecretPromptParams` requires a non-empty `agent_id` string (1..=128
/// printable chars without control chars); omitting it causes `desktopd` to reject the RPC with
/// `invalid_input: missing field agent_id`.
pub fn resolve_desktop_agent_id(agent: Option<&AgentId>, device: Option<&DeviceName>) -> String {
    if let Some(a) = agent
        && let Some(clean) = sanitize_desktop_agent_id(&a.to_string())
    {
        return clean;
    }
    if let Some(d) = device
        && let Some(clean) = sanitize_desktop_agent_id(&format!("device:{d}"))
    {
        return clean;
    }
    "agent-board".to_owned()
}

/// Outcome of calling local `agent-desktop` UDS `request_secret_prompt`.
pub enum DesktopOutcome {
    Saved(BTreeMap<String, String>),
    Declined,
    Cancelled,
    TimedOut,
    /// `desktopd` socket absent, refused, or returned `backend_error` (Linux / `--headless`).
    Unavailable(String),
}

/// Calls `request_secret_prompt` over the local `agent-desktop` NDJSON UDS socket.
/// Dropping the returned future closes the UDS connection, which immediately cancels the card
/// per the `agent-desktop-142` contract.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
pub async fn desktop_request_secret_prompt(
    socket_path: &Path,
    request_id: &str,
    label: &str,
    reason: &str,
    fields: &[SecretFieldSpec],
    url: Option<&str>,
    agent_id: Option<&str>,
    expires_at: Timestamp,
) -> DesktopOutcome {
    let stream = match tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::UnixStream::connect(socket_path),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(err)) => return DesktopOutcome::Unavailable(format!("uds connect: {err}")),
        Err(_) => return DesktopOutcome::Unavailable("uds connect timed out".to_owned()),
    };

    let effective_agent_id = agent_id
        .and_then(sanitize_desktop_agent_id)
        .unwrap_or_else(|| "agent-board".to_owned());
    let clean_reason = sanitize_desktop_reason(reason);
    let mut params = json!({
        "request_id": request_id,
        "label": label,
        "reason": clean_reason,
        "agent_id": effective_agent_id,
        "expires_at": expires_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    });
    if !fields.is_empty() {
        params["fields"] = json!(fields);
    }
    if let Some(u) = url {
        params["url"] = json!(u);
    }
    let req = json!({
        "id": 1,
        "caller": "agent-board",
        "method": {
            "method": "request_secret_prompt",
            "params": params,
        }
    });
    let mut line = match serde_json::to_string(&req) {
        Ok(s) => s,
        Err(err) => return DesktopOutcome::Unavailable(format!("serialize uds request: {err}")),
    };
    line.push('\n');

    let (reader, mut writer) = stream.into_split();
    if let Err(err) = writer.write_all(line.as_bytes()).await {
        return DesktopOutcome::Unavailable(format!("uds write: {err}"));
    }
    if let Err(err) = writer.flush().await {
        return DesktopOutcome::Unavailable(format!("uds flush: {err}"));
    }

    let mut buf_reader = BufReader::new(reader);
    let mut resp_line = String::new();
    match buf_reader.read_line(&mut resp_line).await {
        Ok(0) => {
            resp_line.zeroize();
            return DesktopOutcome::Unavailable("uds closed before response".to_owned());
        }
        Ok(_) => {}
        Err(err) => {
            resp_line.zeroize();
            return DesktopOutcome::Unavailable(format!("uds read: {err}"));
        }
    }

    let parsed: Result<Value, _> = serde_json::from_str(resp_line.trim());
    resp_line.zeroize();

    let val = match parsed {
        Ok(v) => v,
        Err(err) => return DesktopOutcome::Unavailable(format!("uds bad json: {err}")),
    };

    if val["ok"].as_str() != Some("ok") {
        let code = val["error"]["code"].as_str().unwrap_or("unknown");
        let msg = val["error"]["message"].as_str().unwrap_or("uds error");
        return DesktopOutcome::Unavailable(format!("{code}: {msg}"));
    }

    let result = &val["result"];
    match result["status"].as_str() {
        Some("saved") => {
            let mut map = BTreeMap::new();
            if let Some(obj) = result["values"].as_object() {
                for (k, v) in obj {
                    if let Some(s) = v.as_str() {
                        map.insert(k.clone(), s.to_owned());
                    }
                }
            }
            DesktopOutcome::Saved(map)
        }
        Some("declined") => DesktopOutcome::Declined,
        Some("cancelled") => DesktopOutcome::Cancelled,
        Some("timed_out") => DesktopOutcome::TimedOut,
        other => DesktopOutcome::Unavailable(format!("unexpected status: {other:?}")),
    }
}

#[cfg(not(unix))]
#[allow(clippy::too_many_arguments)]
pub async fn desktop_request_secret_prompt(
    _socket_path: &Path,
    _request_id: &str,
    _label: &str,
    _reason: &str,
    _fields: &[SecretFieldSpec],
    _url: Option<&str>,
    _agent_id: Option<&str>,
    _expires_at: Timestamp,
) -> DesktopOutcome {
    DesktopOutcome::Unavailable("uds not supported on this platform".to_owned())
}

/// Sends `cancel_secret_prompt` on a fresh UDS connection to dismiss an active/queued card.
#[cfg(unix)]
pub async fn desktop_cancel_secret_prompt(socket_path: &Path, request_id: &str) {
    let Ok(Ok(stream)) = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::UnixStream::connect(socket_path),
    )
    .await
    else {
        return;
    };
    let req = json!({
        "id": 2,
        "caller": "agent-board",
        "method": {
            "method": "cancel_secret_prompt",
            "params": { "request_id": request_id }
        }
    });
    let Ok(mut line) = serde_json::to_string(&req) else {
        return;
    };
    line.push('\n');
    let (reader, mut writer) = stream.into_split();
    if writer.write_all(line.as_bytes()).await.is_ok() {
        let _ = writer.flush().await;
        let mut buf = BufReader::new(reader);
        let mut ack = String::new();
        let _ = tokio::time::timeout(Duration::from_secs(2), buf.read_line(&mut ack)).await;
    }
}

#[cfg(not(unix))]
pub async fn desktop_cancel_secret_prompt(_socket_path: &Path, _request_id: &str) {}

/// Formats the wake message sent via [`InteractiveHost::wake`] when a detached secret request
/// finishes. Never contains any secret bytes.
pub fn format_secret_wake_message(
    label: &str,
    request_id: &str,
    status: SecretPromptStatus,
    file: Option<&str>,
    expires_at: Option<Timestamp>,
) -> String {
    match status {
        SecretPromptStatus::Saved => {
            let file_display = file.unwrap_or("<unavailable>");
            let exp_display = expires_at
                .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| "unknown".to_owned());
            format!(
                "Secret request \"{label}\" ({request_id}) saved.\n\
                 file: {file_display}\n\
                 expires_at: {exp_display}\n\
                 Pipe this file directly into commands (for example `sudo -S -p \"\" <cmd> < \"{file_display}\"`) \
                 and never read or print its contents into chat."
            )
        }
        SecretPromptStatus::Declined => {
            format!("Secret request \"{label}\" ({request_id}) was declined by the user.")
        }
        SecretPromptStatus::TimedOut => {
            format!("Secret request \"{label}\" ({request_id}) timed out before it was answered.")
        }
        SecretPromptStatus::Cancelled => {
            format!("Secret request \"{label}\" ({request_id}) was cancelled.")
        }
        SecretPromptStatus::Pending | SecretPromptStatus::Unknown => {
            format!("Secret request \"{label}\" ({request_id}) updated.")
        }
    }
}

/// Wakes the requesting interactive session via [`InteractiveHost::wake`].
/// Returns `true` if a wake message was delivered.
pub async fn wake_session(
    host: Option<&dyn InteractiveHost>,
    config: &Config,
    agent: Option<&AgentId>,
    message: &str,
) -> bool {
    let Some(agent_id) = agent else {
        return false;
    };
    let session_id = agent_id.native();
    if session_id.is_empty() {
        return false;
    }
    if let Some(h) = host.filter(|h| h.kind() != "none") {
        if let Err(err) = h.wake(session_id, message, false).await {
            tracing::warn!(
                agent = %agent_id,
                host = h.kind(),
                "waking session after secret completion failed: {err:#}"
            );
            return false;
        }
        return true;
    }
    let Some(local) = resolve_local_host(config) else {
        tracing::debug!(
            agent = %agent_id,
            "no local InteractiveHost available to wake session after secret completion"
        );
        return false;
    };
    if let Err(err) = local.wake(session_id, message, false).await {
        tracing::warn!(
            agent = %agent_id,
            host = local.kind(),
            "waking local InteractiveHost session after secret completion failed: {err:#}"
        );
        return false;
    }
    true
}

/// Validated inputs for [`execute_request_secret`].
#[derive(Debug, Clone)]
pub struct RequestSecretParams {
    pub label: String,
    pub reason: String,
    pub fields: Vec<SecretFieldSpec>,
    pub delivery: SecretDelivery,
    pub ttl_secs: u64,
    pub sudo_scope: Option<String>,
    pub url: Option<String>,
    pub idempotency_key: Option<String>,
}

impl RequestSecretParams {
    #[allow(clippy::too_many_arguments)]
    pub fn validate(
        label: String,
        reason: String,
        fields: Vec<SecretFieldSpec>,
        delivery: Option<SecretDelivery>,
        ttl_secs: Option<u64>,
        sudo_scope: Option<String>,
        url: Option<String>,
        idempotency_key: Option<String>,
    ) -> Result<Self> {
        let label = label.trim();
        if label.is_empty() {
            bail!("label must not be empty");
        }
        if label.chars().count() > SECRET_LABEL_CHARS_MAX {
            bail!("label exceeds {SECRET_LABEL_CHARS_MAX} characters");
        }
        if label.chars().any(char::is_control) {
            bail!("label must not contain control characters");
        }
        let reason = reason.trim();
        if reason.is_empty() {
            bail!("reason must not be empty");
        }
        if reason.chars().count() > SECRET_REASON_CHARS_MAX {
            bail!("reason exceeds {SECRET_REASON_CHARS_MAX} characters");
        }
        let fields = validate_secret_fields(&fields).map_err(anyhow::Error::msg)?;
        let delivery = delivery.unwrap_or(SecretDelivery::File);
        match delivery {
            SecretDelivery::File => {}
            SecretDelivery::Ref => {
                bail!(
                    "delivery=\"ref\" is not yet supported; use delivery=\"file\" or omit delivery"
                )
            }
            SecretDelivery::Unknown => {
                bail!("unsupported delivery mode; use delivery=\"file\"")
            }
        }
        let sudo_scope = sudo_scope
            .as_deref()
            .map(|raw| validate_sudo_scope(raw).map_err(anyhow::Error::msg))
            .transpose()?;
        let url = url
            .as_deref()
            .map(|raw| validate_secret_url(raw).map_err(anyhow::Error::msg))
            .transpose()?;
        let idempotency_key = idempotency_key
            .as_deref()
            .map(|raw| {
                let t = raw.trim();
                if t.is_empty() || t.chars().count() > SECRET_IDEMPOTENCY_KEY_CHARS_MAX {
                    bail!(
                        "idempotency_key must be 1-{SECRET_IDEMPOTENCY_KEY_CHARS_MAX} characters"
                    );
                }
                if t.chars().any(char::is_control) {
                    bail!("idempotency_key must not contain control characters");
                }
                Ok(t.to_owned())
            })
            .transpose()?;
        let default_ttl = if sudo_scope.is_some() {
            SECRET_SUDO_TTL_SECS_DEFAULT
        } else {
            SECRET_TTL_SECS_DEFAULT
        };
        let ttl_secs = ttl_secs.unwrap_or(default_ttl);
        if !(1..=SECRET_TTL_SECS_MAX).contains(&ttl_secs) {
            bail!("ttl_secs must be between 1 and {SECRET_TTL_SECS_MAX}");
        }
        Ok(Self {
            label: label.to_owned(),
            reason: reason.to_owned(),
            fields,
            delivery,
            ttl_secs,
            sudo_scope,
            url,
            idempotency_key,
        })
    }
}

/// Non-secret status of local `agent-desktop` UDS secret-card dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalPromptState {
    /// Local native macOS card opened via this host's `desktopd` UDS socket.
    Opened,
    /// Local `desktopd` socket existed, but dispatch failed or was rejected (for example
    /// `screen_locked`, `backend_error`, `invalid_input`, or connection failure).
    Unavailable,
    /// Local native card was skipped (socket unconfigured/absent or deduplicated against an
    /// existing in-flight server prompt).
    Skipped,
}

/// Terminal or pending response returned to the `request_secret` MCP tool caller.
/// NEVER carries plaintext secret bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SecretToolOutcome {
    Saved {
        file: String,
        expires_at: Timestamp,
    },
    Pending {
        request_id: String,
        note: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        web_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        device: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local_prompt: Option<LocalPromptState>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local_prompt_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parked_task: Option<TaskId>,
    },
    Declined,
    TimedOut,
    Cancelled,
}

/// Runtime dependencies for [`execute_request_secret`], injectable for deterministic tests.
pub struct SecretRuntime {
    pub vault: SecretVault,
    pub desktop_socket: Option<PathBuf>,
    pub client: Option<Client>,
    pub device: Option<DeviceName>,
    pub agent: Option<AgentId>,
    pub config: Config,
    pub host: Option<Arc<dyn InteractiveHost>>,
    pub sync_wait: Duration,
    pub telegram_delay_secs: u64,
    pub prompt_ttl_secs: u64,
    /// Non-empty remote host runtime name (e.g. `"orcad"` from `ORCA_SERVE_RUNTIME`) when the
    /// interactive client is connected remotely rather than viewing this host's display.
    pub remote_serve_runtime: Option<String>,
    /// True when executing inside a daemon-managed ACP worker (`BOARD_MANAGED=1`) that ends
    /// its process when the turn finishes rather than staying alive for `InteractiveHost::wake`.
    pub managed_worker: bool,
    /// Optional assigned board task id (from `BOARD_TASK`), used for task-scoped vault reuse
    /// and server-side task parking on detach.
    pub task_id: Option<TaskId>,
}

impl SecretRuntime {
    pub fn from_ctx(ctx: &crate::ops::Ctx) -> Result<Self> {
        let vault = SecretVault::from_env()?;
        let sync_wait = std::env::var("BOARD_SECRET_SYNC_WAIT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or_else(|| Duration::from_secs(SECRET_SYNC_WAIT_SECS_DEFAULT));
        let remote_serve_runtime = detect_remote_serve_runtime();
        let telegram_delay_secs = if remote_serve_runtime.is_some() {
            0
        } else {
            LOCAL_UDS_TELEGRAM_DELAY_SECS
        };
        let managed_worker = crate::acp_runner::is_managed_env();
        let task_id = std::env::var(crate::acp_runner::BOARD_TASK_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<TaskId>().ok());
        Ok(Self {
            vault,
            desktop_socket: default_desktop_socket_path(),
            client: Some(ctx.client.clone()),
            device: ctx.config.device.clone(),
            agent: ctx.client.agent().cloned(),
            config: ctx.config.clone(),
            host: None,
            sync_wait,
            telegram_delay_secs,
            prompt_ttl_secs: board_proto::SECRET_PROMPT_TTL_SECS_DEFAULT,
            remote_serve_runtime,
            managed_worker,
            task_id,
        })
    }
}

enum DetachState {
    /// Still inside the synchronous wait window; coordinator delivers via `sync_tx`.
    Waiting(Option<oneshot::Sender<SecretToolOutcome>>),
    /// `sync_wait` expired; caller is checking `detach_secret` before deciding whether to
    /// return synchronously or detach. Background coordinator waits before calling `wake_session`.
    Detaching,
    /// Caller already returned a terminal outcome synchronously; background coordinator must not wake.
    ReturnedSync,
    /// Caller returned `Pending`; background coordinator owns asynchronous `wake_session`.
    Detached,
}

struct DetachGate {
    state: DetachState,
    resolved: Option<(SecretToolOutcome, bool)>,
    state_notify: Arc<Notify>,
}

/// Ensures `DetachState::Detaching` always transitions cleanly (even if `execute_request_secret`
/// is cancelled mid-`detach_secret`) so the background coordinator never stalls waiting to wake.
struct DetachPhaseGuard {
    gate: Arc<Mutex<DetachGate>>,
    armed: bool,
}

impl DetachPhaseGuard {
    fn new(gate: Arc<Mutex<DetachGate>>) -> Self {
        Self { gate, armed: true }
    }

    fn finish_sync(mut self) {
        self.armed = false;
        let notify = {
            let mut g = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
            g.state = DetachState::ReturnedSync;
            Arc::clone(&g.state_notify)
        };
        notify.notify_waiters();
    }

    fn finish_detached_or_take_resolved(mut self) -> Option<SecretToolOutcome> {
        self.armed = false;
        let (resolved, notify) = {
            let mut g = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((outcome, _)) = g.resolved.clone() {
                g.state = DetachState::ReturnedSync;
                (Some(outcome), Arc::clone(&g.state_notify))
            } else {
                g.state = DetachState::Detached;
                (None, Arc::clone(&g.state_notify))
            }
        };
        notify.notify_waiters();
        resolved
    }
}

impl Drop for DetachPhaseGuard {
    fn drop(&mut self) {
        if self.armed {
            let notify = {
                let mut g = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
                if matches!(g.state, DetachState::Detaching) {
                    g.state = DetachState::Detached;
                }
                Arc::clone(&g.state_notify)
            };
            notify.notify_waiters();
        }
    }
}

async fn wait_for_gate_resolved(
    gate: &Mutex<DetachGate>,
    resolved_notify: &Notify,
    timeout: Duration,
) -> Option<SecretToolOutcome> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let notified = resolved_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        {
            let g = gate.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((outcome, _)) = g.resolved.clone() {
                return Some(outcome);
            }
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            let g = gate.lock().unwrap_or_else(PoisonError::into_inner);
            return g.resolved.as_ref().map(|(o, _)| o.clone());
        }
    }
}

/// Executes a full `request_secret` call:
/// 1. Sweeps expired local secrets and checks `idempotency_key` / `sudo_scope` reuse.
/// 2. Dispatches local `agent-desktop` UDS card (primary on macOS) and/or Tailscale Web UI
///    fallback card (remote/headless/phone).
/// 3. Waits up to `runtime.sync_wait` (~45s); if still unanswered, detaches cleanly and
///    wakes the session via [`InteractiveHost::wake`] when answered or declined later.
#[allow(clippy::disallowed_methods)] // wall-clock boundary for local MCP secret vault
pub async fn execute_request_secret(
    params: RequestSecretParams,
    runtime: SecretRuntime,
) -> Result<SecretToolOutcome> {
    let now = Utc::now();
    runtime.vault.sweep_expired(now);

    let session = if runtime.managed_worker
        && let Some(task_id) = runtime.task_id.as_ref()
    {
        sanitize_secret_session(&format!("task_{task_id}"))
    } else {
        match (&runtime.agent, &runtime.device) {
            (Some(agent), _) => sanitize_secret_session(agent.as_str()),
            (None, Some(dev)) => sanitize_secret_session(&format!("device_{dev}")),
            (None, None) => "default".to_owned(),
        }
    };

    if let Some(idem) = params.idempotency_key.as_deref()
        && let Some(hit) = runtime
            .vault
            .find_reusable_by_idempotency(&session, idem, now)
    {
        return Ok(SecretToolOutcome::Saved {
            file: hit.file.display().to_string(),
            expires_at: hit.expires_at,
        });
    }
    if let Some(scope) = params.sudo_scope.as_deref()
        && let Some(hit) = runtime
            .vault
            .find_reusable_by_sudo_scope(&session, scope, now)
    {
        return Ok(SecretToolOutcome::Saved {
            file: hit.file.display().to_string(),
            expires_at: hit.expires_at,
        });
    }

    let mut request_id = format!("sec-{}", random_hex_12());
    let mut prompt_expires_at = now + TimeDelta::seconds(runtime.prompt_ttl_secs as i64);
    let device_name = runtime.device.as_ref().map(ToString::to_string);
    let desktop_agent_id =
        resolve_desktop_agent_id(runtime.agent.as_ref(), runtime.device.as_ref());

    // 1. Start local macOS `agent-desktop` UDS prompt when a socket path exists.
    let (mut uds_handle, mut local_prompt_state, mut local_prompt_reason) =
        match runtime.desktop_socket.clone() {
            None => {
                let reason = "local desktop socket not configured".to_owned();
                tracing::info!(
                    request_id = %request_id,
                    device = ?device_name,
                    reason = %reason,
                    "request_secret: local desktop UDS skipped"
                );
                (None, LocalPromptState::Skipped, Some(reason))
            }
            Some(sock) if !sock.exists() => {
                let reason = format!("desktopd socket not found at {}", sock.display());
                tracing::info!(
                    request_id = %request_id,
                    device = ?device_name,
                    socket = %sock.display(),
                    "request_secret: local desktop UDS skipped"
                );
                (None, LocalPromptState::Skipped, Some(reason))
            }
            Some(sock) => {
                let req_id = request_id.clone();
                let label = params.label.clone();
                let reason = params.reason.clone();
                let fields = params.fields.clone();
                let url = params.url.clone();
                let agent_str = desktop_agent_id.clone();
                let handle = tokio::spawn(async move {
                    desktop_request_secret_prompt(
                        &sock,
                        &req_id,
                        &label,
                        &reason,
                        &fields,
                        url.as_deref(),
                        Some(&agent_str),
                        prompt_expires_at,
                    )
                    .await
                });
                (Some(handle), LocalPromptState::Opened, None)
            }
        };

    // Give local UDS a brief moment to report fast refusal / `--headless` `backend_error` /
    // `screen_locked` (or fast answer in tests) so headless or locked hosts ping Telegram
    // immediately without delay.
    let mut uds_active = uds_handle.is_some();
    if let Some(handle) = uds_handle.as_mut() {
        match tokio::time::timeout(Duration::from_millis(UDS_FAST_PROBE_MS), handle).await {
            Ok(Ok(DesktopOutcome::Unavailable(reason))) => {
                tracing::warn!(
                    request_id = %request_id,
                    device = ?device_name,
                    reason = %reason,
                    "request_secret: local desktop UDS unavailable; falling back to Web UI"
                );
                uds_handle = None;
                uds_active = false;
                local_prompt_state = LocalPromptState::Unavailable;
                local_prompt_reason = Some(reason);
            }
            Ok(Err(join_err)) => {
                let reason = format!("uds task failed: {join_err}");
                tracing::warn!(
                    request_id = %request_id,
                    device = ?device_name,
                    reason = %reason,
                    "request_secret: local desktop UDS task failed; falling back to Web UI"
                );
                uds_handle = None;
                uds_active = false;
                local_prompt_state = LocalPromptState::Unavailable;
                local_prompt_reason = Some(reason);
            }
            Ok(Ok(DesktopOutcome::Saved(mut values))) => {
                let saved = runtime.vault.write_secret(
                    &session,
                    &request_id,
                    &params.label,
                    params.fields.len(),
                    &mut values,
                    params.ttl_secs,
                    params.sudo_scope.clone(),
                    params.idempotency_key.clone(),
                    Utc::now(),
                )?;
                return Ok(SecretToolOutcome::Saved {
                    file: saved.file.display().to_string(),
                    expires_at: saved.expires_at,
                });
            }
            Ok(Ok(DesktopOutcome::Declined)) => return Ok(SecretToolOutcome::Declined),
            Ok(Ok(DesktopOutcome::Cancelled)) => return Ok(SecretToolOutcome::Cancelled),
            Ok(Ok(DesktopOutcome::TimedOut)) => return Ok(SecretToolOutcome::TimedOut),
            Err(_) => {
                // Still open and waiting on the user at this host's Mac display.
                if let Some(rt) = runtime.remote_serve_runtime.as_deref() {
                    let host_label = device_name.as_deref().unwrap_or("this host");
                    let note = format!(
                        "opened on remote host {host_label} ({ORCA_SERVE_RUNTIME_ENV}={rt}); \
                         users on another device should open web_url or Orca Agent Fleet"
                    );
                    tracing::info!(
                        request_id = %request_id,
                        device = ?device_name,
                        remote_serve_runtime = %rt,
                        "request_secret: local desktop UDS card opened on remote-served host; \
                         immediate Web/Telegram notification enabled"
                    );
                    local_prompt_reason = Some(note);
                } else {
                    tracing::info!(
                        request_id = %request_id,
                        device = ?device_name,
                        "request_secret: local desktop UDS card opened"
                    );
                }
            }
        }
    }

    // 2. Open Tailscale Web fallback card on `board-server` (immediately notifies Telegram when
    //    local UDS is unavailable OR when running under a remote-served host like `orcad`;
    //    otherwise delays by `telegram_delay_secs` while the local native card is open).
    let mut web_url: Option<String> = None;
    let mut web_open = false;
    if let (Some(client), Some(device)) = (runtime.client.as_ref(), runtime.device.as_ref()) {
        let create = CreateSecretPrompt {
            request_id: Some(request_id.clone()),
            device: device.clone(),
            agent: runtime.agent.clone(),
            session: session.clone(),
            label: params.label.clone(),
            reason: params.reason.clone(),
            fields: params.fields.clone(),
            url: params.url.clone(),
            sudo_scope: params.sudo_scope.clone(),
            idempotency_key: params.idempotency_key.clone(),
            ttl_secs: Some(params.ttl_secs),
            prompt_ttl_secs: Some(runtime.prompt_ttl_secs),
            notify_telegram_after_secs: Some(
                if uds_active && runtime.remote_serve_runtime.is_none() {
                    runtime.telegram_delay_secs
                } else {
                    0
                },
            ),
            task_id: runtime.task_id.clone(),
            park_task_on_detach: runtime.managed_worker,
        };
        match client.create_secret(&create).await {
            Ok(view) => {
                web_open = true;
                web_url = view.web_url;
                prompt_expires_at = view.expires_at;
                if view.request_id != request_id {
                    // Deduplicated against an existing in-flight prompt for
                    // `(device, session, idempotency_key)`. Cancel any duplicate local UDS
                    // prompt started under the discarded local ID and adopt `view.request_id`
                    // for all server calls (`wait`/`detach`/`cancel`) and `Pending`.
                    let discarded_local_id = std::mem::replace(&mut request_id, view.request_id);
                    if let Some(h) = uds_handle.take() {
                        h.abort();
                    }
                    if uds_active {
                        uds_active = false;
                        local_prompt_state = LocalPromptState::Skipped;
                        local_prompt_reason = Some(
                            "deduplicated against existing in-flight secret request".to_owned(),
                        );
                        if let Some(sock) = runtime.desktop_socket.as_deref() {
                            desktop_cancel_secret_prompt(sock, &discarded_local_id).await;
                        }
                    }
                }
            }
            Err(err) => {
                if !uds_active {
                    bail!(
                        "no local desktop secret card is available ({}) and opening the Tailscale \
                         Web fallback card failed: {err:#}",
                        local_prompt_reason.as_deref().unwrap_or("unavailable")
                    );
                }
                tracing::debug!(
                    "opening Web fallback secret card failed (UDS still active): {err:#}"
                );
            }
        }
    } else if !uds_active {
        bail!(
            "no local desktop secret card is available ({}) and no board server/device is \
             configured for Tailscale Web fallback",
            local_prompt_reason.as_deref().unwrap_or("unavailable")
        );
    }

    let uds_diag = Arc::new(Mutex::new((local_prompt_state, local_prompt_reason)));
    let uds_abort_handle = uds_handle.as_ref().map(|h| h.abort_handle());
    let (sync_tx, sync_rx) = oneshot::channel::<SecretToolOutcome>();
    let resolved_notify = Arc::new(Notify::new());
    let state_notify = Arc::new(Notify::new());
    let gate = Arc::new(Mutex::new(DetachGate {
        state: DetachState::Waiting(Some(sync_tx)),
        resolved: None,
        state_notify: Arc::clone(&state_notify),
    }));

    // 3. Background coordinator racing local UDS vs Tailscale Web fallback. Stays alive after
    //    the 45s sync detach so an answer at any later point writes the 0600 file and wakes
    //    the session via `InteractiveHost::wake`.
    let bg_gate = Arc::clone(&gate);
    let bg_uds_diag = Arc::clone(&uds_diag);
    let bg_resolved_notify = Arc::clone(&resolved_notify);
    let bg_state_notify = Arc::clone(&state_notify);
    let bg_vault = runtime.vault.clone();
    let bg_desktop_socket = runtime.desktop_socket.clone();
    let bg_client = runtime.client.clone();
    let bg_agent = runtime.agent.clone();
    let bg_config = runtime.config.clone();
    let bg_host = runtime.host.clone();
    let bg_managed_worker = runtime.managed_worker;
    let bg_session = session.clone();
    let bg_request_id = request_id.clone();
    let bg_params = params.clone();

    tokio::spawn(async move {
        let (outcome, already_woken) = coordinate_ui_surfaces(
            uds_handle,
            web_open,
            &bg_vault,
            bg_desktop_socket.as_deref(),
            bg_client.as_ref(),
            &bg_session,
            &bg_request_id,
            &bg_params,
            prompt_expires_at,
            &bg_uds_diag,
        )
        .await;

        let should_wake = loop {
            let notified = bg_state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let wait = {
                let mut g = bg_gate.lock().unwrap_or_else(PoisonError::into_inner);
                if g.resolved.is_none() {
                    g.resolved = Some((outcome.clone(), already_woken));
                }
                match &mut g.state {
                    DetachState::Waiting(tx_slot) => {
                        let tx = tx_slot.take();
                        g.state = DetachState::ReturnedSync;
                        drop(g);
                        bg_resolved_notify.notify_waiters();
                        if let Some(tx) = tx {
                            let _ = tx.send(outcome.clone());
                        }
                        break false;
                    }
                    DetachState::Detaching => {
                        drop(g);
                        bg_resolved_notify.notify_waiters();
                        true
                    }
                    DetachState::ReturnedSync => {
                        drop(g);
                        bg_resolved_notify.notify_waiters();
                        break false;
                    }
                    DetachState::Detached => {
                        drop(g);
                        bg_resolved_notify.notify_waiters();
                        break true;
                    }
                }
            };
            if wait {
                notified.await;
            }
        };

        if should_wake && !already_woken && (!bg_managed_worker || bg_host.is_some()) {
            let (status, file, expires_at) = match &outcome {
                SecretToolOutcome::Saved { file, expires_at } => (
                    SecretPromptStatus::Saved,
                    Some(file.as_str()),
                    Some(*expires_at),
                ),
                SecretToolOutcome::Declined => (SecretPromptStatus::Declined, None, None),
                SecretToolOutcome::TimedOut => (SecretPromptStatus::TimedOut, None, None),
                SecretToolOutcome::Cancelled => (SecretPromptStatus::Cancelled, None, None),
                SecretToolOutcome::Pending { .. } => (SecretPromptStatus::Pending, None, None),
            };
            let msg = format_secret_wake_message(
                &bg_params.label,
                &bg_request_id,
                status,
                file,
                expires_at,
            );
            wake_session(bg_host.as_deref(), &bg_config, bg_agent.as_ref(), &msg).await;
        }
    });

    // 4. Synchronous wait up to ~45s before cleanly detaching.
    match tokio::time::timeout(runtime.sync_wait, sync_rx).await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(_)) => Ok(SecretToolOutcome::Cancelled),
        Err(_) => {
            // Atomically enter `Detaching` (pausing background wakes while `detach_secret` is
            // checked) or return immediately if the coordinator already finished.
            let already = {
                let mut g = gate.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some((outcome, _)) = g.resolved.clone() {
                    g.state = DetachState::ReturnedSync;
                    Some(outcome)
                } else {
                    g.state = DetachState::Detaching;
                    None
                }
            };
            if let Some(outcome) = already {
                state_notify.notify_waiters();
                return Ok(outcome);
            }
            let detach_guard = DetachPhaseGuard::new(Arc::clone(&gate));

            // Inform `board-server` that this request has detached so a subsequent Web UI
            // delivery via `board watch` triggers `InteractiveHost::wake` directly (or, for
            // managed ACP workers, parks the task as `blocked` until answered).
            let mut parked_task: Option<TaskId> = None;
            if web_open
                && let Some(client) = runtime.client.as_ref()
                && let Ok(Ok(mut resp)) =
                    tokio::time::timeout(Duration::from_secs(2), client.detach_secret(&request_id))
                        .await
            {
                if resp.status == SecretPromptStatus::Pending {
                    parked_task = resp.parked_task;
                } else {
                    let outcome = if resp.status == SecretPromptStatus::Saved
                        && !resp.delivered_by_daemon
                        && resp.values.is_none()
                    {
                        // Another local surface (background `wait_secret` or local UDS) already
                        // consumed the payload and is writing the 0600 file; wait briefly for it.
                        if let Some(coord_outcome) =
                            wait_for_gate_resolved(&gate, &resolved_notify, Duration::from_secs(2))
                                .await
                        {
                            coord_outcome
                        } else {
                            finish_web_response(
                                Some(resp),
                                &runtime.vault,
                                &session,
                                &request_id,
                                &params,
                            )
                            .await
                            .0
                        }
                    } else if resp.status == SecretPromptStatus::Saved && resp.values.is_some() {
                        // `detach_secret` consumed the one-shot `direct_values`; write the 0600
                        // file and zeroize `resp.values` right here.
                        finish_web_response(
                            Some(resp),
                            &runtime.vault,
                            &session,
                            &request_id,
                            &params,
                        )
                        .await
                        .0
                    } else {
                        let existing = {
                            let g = gate.lock().unwrap_or_else(PoisonError::into_inner);
                            g.resolved.as_ref().map(|(o, _)| o.clone())
                        };
                        if let Some(outcome) = existing
                            && !matches!(resp.status, SecretPromptStatus::Saved)
                        {
                            if let Some(ref mut vals) = resp.values {
                                zeroize_values(vals);
                            }
                            outcome
                        } else {
                            finish_web_response(
                                Some(resp),
                                &runtime.vault,
                                &session,
                                &request_id,
                                &params,
                            )
                            .await
                            .0
                        }
                    };

                    // Returning terminal outcome synchronously: suppress any background wake and
                    // dismiss any still-open local UDS card.
                    detach_guard.finish_sync();
                    if let Some(abort) = uds_abort_handle {
                        let was_open = !abort.is_finished();
                        abort.abort();
                        if was_open
                            && uds_active
                            && let Some(sock) = runtime.desktop_socket.as_deref()
                        {
                            desktop_cancel_secret_prompt(sock, &request_id).await;
                        }
                    }
                    return Ok(outcome);
                }
            }

            if let Some(outcome) = detach_guard.finish_detached_or_take_resolved() {
                return Ok(outcome);
            }
            let (local_prompt, local_prompt_reason) = {
                let g = uds_diag.lock().unwrap_or_else(PoisonError::into_inner);
                (Some(g.0), g.1.clone())
            };
            let note = if let Some(ref tid) = parked_task {
                format_detached_parked_note(tid, &request_id)
            } else if runtime.managed_worker {
                format_detached_managed_unparked_note(&request_id)
            } else {
                PENDING_DETACH_NOTE.to_owned()
            };
            Ok(SecretToolOutcome::Pending {
                request_id,
                note,
                web_url,
                device: device_name,
                local_prompt,
                local_prompt_reason,
                parked_task,
            })
        }
    }
}

/// Races local UDS card and server Web fallback wait loop until one resolves, cancelling the
/// losing surface and writing the `0600` file if not already written by `board watch`.
#[allow(clippy::too_many_arguments, clippy::disallowed_methods)]
async fn coordinate_ui_surfaces(
    mut uds_handle: Option<tokio::task::JoinHandle<DesktopOutcome>>,
    web_open: bool,
    vault: &SecretVault,
    desktop_socket: Option<&Path>,
    client: Option<&Client>,
    session: &str,
    request_id: &str,
    params: &RequestSecretParams,
    prompt_expires_at: Timestamp,
    uds_diag: &Mutex<(LocalPromptState, Option<String>)>,
) -> (SecretToolOutcome, bool) {
    let wait_client = web_open.then_some(client).flatten().cloned();
    let web_req_id = request_id.to_owned();
    let web_fut = async move {
        let Some(client) = wait_client else {
            return std::future::pending::<Option<board_proto::SecretWaitResponse>>().await;
        };
        loop {
            match client
                .wait_secret(&web_req_id, SECRET_WAIT_SECS_DEFAULT)
                .await
            {
                Ok(resp) if resp.status != SecretPromptStatus::Pending => return Some(resp),
                Ok(_) => {
                    if Utc::now() >= prompt_expires_at {
                        return Some(board_proto::SecretWaitResponse {
                            request_id: web_req_id,
                            status: SecretPromptStatus::TimedOut,
                            file: None,
                            expires_at: None,
                            delivered_by_daemon: false,
                            woken: false,
                            values: None,
                            parked_task: None,
                        });
                    }
                }
                Err(_) => {
                    if Utc::now() >= prompt_expires_at {
                        return Some(board_proto::SecretWaitResponse {
                            request_id: web_req_id,
                            status: SecretPromptStatus::TimedOut,
                            file: None,
                            expires_at: None,
                            delivered_by_daemon: false,
                            woken: false,
                            values: None,
                            parked_task: None,
                        });
                    }
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    };
    tokio::pin!(web_fut);

    loop {
        if let Some(handle) = uds_handle.as_mut() {
            tokio::select! {
                uds_res = handle => {
                    uds_handle = None;
                    match uds_res {
                        Ok(DesktopOutcome::Unavailable(reason)) => {
                            tracing::warn!(
                                request_id = %request_id,
                                reason = %reason,
                                "request_secret: local desktop UDS became unavailable while waiting"
                            );
                            let mut g = uds_diag.lock().unwrap_or_else(PoisonError::into_inner);
                            *g = (LocalPromptState::Unavailable, Some(reason));
                            drop(g);
                            if !web_open {
                                return (SecretToolOutcome::Cancelled, false);
                            }
                            continue;
                        }
                        Err(join_err) => {
                            let reason = format!("uds task failed: {join_err}");
                            tracing::warn!(
                                request_id = %request_id,
                                reason = %reason,
                                "request_secret: local desktop UDS task failed while waiting"
                            );
                            let mut g = uds_diag.lock().unwrap_or_else(PoisonError::into_inner);
                            *g = (LocalPromptState::Unavailable, Some(reason));
                            drop(g);
                            if !web_open {
                                return (SecretToolOutcome::Cancelled, false);
                            }
                            continue;
                        }
                        Ok(DesktopOutcome::Saved(mut values)) => {
                            match vault.write_secret(
                                session,
                                request_id,
                                &params.label,
                                params.fields.len(),
                                &mut values,
                                params.ttl_secs,
                                params.sudo_scope.clone(),
                                params.idempotency_key.clone(),
                                Utc::now(),
                            ) {
                                Ok(saved) => {
                                    if web_open && let Some(c) = client {
                                        let _ = c.cancel_secret(
                                            request_id,
                                            &CancelSecretPrompt {
                                                reason: Some("answered locally".to_owned()),
                                                answered_locally: true,
                                            },
                                        ).await;
                                    }
                                    return (
                                        SecretToolOutcome::Saved {
                                            file: saved.file.display().to_string(),
                                            expires_at: saved.expires_at,
                                        },
                                        false,
                                    );
                                }
                                Err(err) => {
                                    if web_open && let Some(c) = client {
                                        let _ = c.cancel_secret(
                                            request_id,
                                            &CancelSecretPrompt {
                                                reason: Some("saving local secret failed".to_owned()),
                                                answered_locally: false,
                                            },
                                        ).await;
                                    }
                                    tracing::error!("writing local secret file failed: {err:#}");
                                    return (SecretToolOutcome::Cancelled, false);
                                }
                            }
                        }
                        Ok(DesktopOutcome::Declined) => {
                            if web_open && let Some(c) = client {
                                let _ = c.cancel_secret(
                                    request_id,
                                    &CancelSecretPrompt {
                                        reason: Some("declined locally".to_owned()),
                                        answered_locally: false,
                                    },
                                ).await;
                            }
                            return (SecretToolOutcome::Declined, false);
                        }
                        Ok(DesktopOutcome::Cancelled) => {
                            if web_open
                                && let Some(c) = client
                                && let Ok(view) = c
                                    .cancel_secret(request_id, &CancelSecretPrompt::default())
                                    .await
                                && view.status != SecretPromptStatus::Cancelled
                            {
                                // Another surface (e.g. Web UI decline via `board watch`
                                // `secret.cancel`) already resolved the prompt and dismissed
                                // our local UDS card. Fall through to `web_fut` so we receive
                                // the canonical status and `woken` flag without a duplicate wake.
                                continue;
                            }
                            return (SecretToolOutcome::Cancelled, false);
                        }
                        Ok(DesktopOutcome::TimedOut) => {
                            if web_open && let Some(c) = client {
                                let _ = c.cancel_secret(request_id, &CancelSecretPrompt::default()).await;
                            }
                            return (SecretToolOutcome::TimedOut, false);
                        }
                    }
                }
                web_res = &mut web_fut => {
                    if let Some(h) = uds_handle.take() {
                        h.abort();
                    }
                    if let Some(sock) = desktop_socket {
                        desktop_cancel_secret_prompt(sock, request_id).await;
                    }
                    return finish_web_response(web_res, vault, session, request_id, params).await;
                }
            }
        } else {
            let web_res = (&mut web_fut).await;
            return finish_web_response(web_res, vault, session, request_id, params).await;
        }
    }
}

#[allow(clippy::disallowed_methods)]
async fn finish_web_response(
    resp: Option<board_proto::SecretWaitResponse>,
    vault: &SecretVault,
    session: &str,
    request_id: &str,
    params: &RequestSecretParams,
) -> (SecretToolOutcome, bool) {
    let Some(mut resp) = resp else {
        return (SecretToolOutcome::TimedOut, false);
    };
    let outcome = match resp.status {
        SecretPromptStatus::Saved => {
            if resp.delivered_by_daemon {
                let file = resp.file.unwrap_or_default();
                let expires_at = resp
                    .expires_at
                    .unwrap_or_else(|| Utc::now() + TimeDelta::seconds(params.ttl_secs as i64));
                SecretToolOutcome::Saved { file, expires_at }
            } else if let Some(mut values) = resp.values.take() {
                match vault.write_secret(
                    session,
                    request_id,
                    &params.label,
                    params.fields.len(),
                    &mut values,
                    params.ttl_secs,
                    params.sudo_scope.clone(),
                    params.idempotency_key.clone(),
                    Utc::now(),
                ) {
                    Ok(saved) => SecretToolOutcome::Saved {
                        file: saved.file.display().to_string(),
                        expires_at: saved.expires_at,
                    },
                    Err(err) => {
                        tracing::error!("writing direct-delivered secret file failed: {err:#}");
                        SecretToolOutcome::Cancelled
                    }
                }
            } else {
                // Another local surface (a sibling deduplicated `wait_secret` or local UDS
                // answering and cancelling with `answered_locally = true`) may have just
                // written the 0600 secret file to the local vault.
                let mut found = vault.find_by_request_id(session, request_id, Utc::now());
                if found.is_none() {
                    for _ in 0..25 {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        found = vault.find_by_request_id(session, request_id, Utc::now());
                        if found.is_some() {
                            break;
                        }
                    }
                }
                if let Some(saved) = found {
                    SecretToolOutcome::Saved {
                        file: saved.file.display().to_string(),
                        expires_at: saved.expires_at,
                    }
                } else {
                    SecretToolOutcome::Cancelled
                }
            }
        }
        SecretPromptStatus::Declined => SecretToolOutcome::Declined,
        SecretPromptStatus::TimedOut => SecretToolOutcome::TimedOut,
        SecretPromptStatus::Cancelled
        | SecretPromptStatus::Pending
        | SecretPromptStatus::Unknown => SecretToolOutcome::Cancelled,
    };
    if let Some(ref mut leftover) = resp.values {
        zeroize_values(leftover);
    }
    (outcome, resp.woken)
}
