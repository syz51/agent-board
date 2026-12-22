//! Single-user OAuth 2.1 Authorization Server for the remote MCP gateway.
//!
//! Implements:
//! - RFC 9728 Protected Resource Metadata (`/.well-known/oauth-protected-resource`)
//! - RFC 8414 Authorization Server Metadata (`/.well-known/oauth-authorization-server`)
//! - RFC 7591 Dynamic Client Registration (`POST /oauth/register`) with redirect URI prefix pinning
//! - Optional pre-configured static OAuth client (`client_id` + `client_secret`)
//! - OAuth 2.1 Authorization Code flow with mandatory PKCE (`S256`), long `state` support
//!   (up to 8 KiB for Gemini), CSRF-protected single-user passphrase login, and rate limiting
//! - Rotating refresh tokens and SHA-256-hashed token persistence in SQLite.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use argon2::Argon2;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use board_proto::Timestamp;
use chrono::{TimeDelta, Utc};
use hmac::{Hmac, KeyInit, Mac};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq as _;
use url::Url;

/// Maximum `state` parameter length in bytes. Gemini sends opaque state strings
/// exceeding 2,000 characters, so 8 KiB gives ample headroom while bounding storage.
pub const MAX_STATE_BYTES: usize = 8192;
pub const MAX_REDIRECT_URI_BYTES: usize = 2048;
pub const MAX_REDIRECT_URIS_PER_CLIENT: usize = 32;
pub const MAX_CLIENT_NAME_BYTES: usize = 200;
pub const MAX_SCOPE_BYTES: usize = 512;
pub const DEFAULT_SCOPE: &str = "board:admin";

const AUTH_REQUEST_TTL_SECS: i64 = 600; // 10 minutes
const AUTH_CODE_TTL_SECS: i64 = 300; // 5 minutes
const ACCESS_TOKEN_TTL_SECS: i64 = 3600; // 1 hour
const REFRESH_TOKEN_TTL_SECS: i64 = 90 * 24 * 3600; // 90 days
const MAX_LOGIN_FAILURES_PER_WINDOW: usize = 10;
const MAX_GLOBAL_LOGIN_FAILURES_PER_WINDOW: usize = 20;
const MAX_TRACKED_FAILURE_IPS: usize = 1024;
const LOGIN_FAILURE_WINDOW_SECS: i64 = 600;
/// Sliding window duration for `POST /oauth/register` rate limiting (10 minutes).
pub const DCR_RATE_LIMIT_WINDOW_SECS: i64 = 600;
/// Maximum `POST /oauth/register` attempts per client IP per sliding window.
pub const MAX_DCR_PER_IP_PER_WINDOW: usize = 20;
/// Maximum global `POST /oauth/register` attempts across all IPs per sliding window.
pub const MAX_GLOBAL_DCR_PER_WINDOW: usize = 60;
/// Maximum distinct IP entries retained in the in-memory DCR rate-limit tracker.
pub const MAX_TRACKED_DCR_IPS: usize = 1024;
/// Age after which a DCR client with no active tokens or in-flight auth is pruned (1 hour).
pub const STALE_DCR_CLIENT_TTL_SECS: i64 = 3600;
/// Hard cap on stored rows in `oauth_clients` to bound shared volume growth.
pub const MAX_OAUTH_CLIENTS: usize = 256;

/// Injectable clock for deterministic expiry and rate-limit tests.
pub type Clock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

#[allow(clippy::disallowed_methods)] // default wall-clock implementation for OAuth
pub fn system_clock() -> Clock {
    Arc::new(Utc::now)
}

/// Optional pre-configured static OAuth client (for clients using static Client ID/Secret).
#[derive(Debug, Clone)]
pub struct StaticClient {
    pub client_id: String,
    pub client_secret: String,
}

/// Argon2id hash of the single-user admin passphrase with a random per-startup salt.
#[derive(Clone)]
pub struct PassphraseHash {
    salt: [u8; 16],
    digest: [u8; 32],
}

impl fmt::Debug for PassphraseHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PassphraseHash([REDACTED])")
    }
}

impl PassphraseHash {
    /// Derives an Argon2id hash with a fresh random 16-byte salt.
    pub fn from_passphrase(passphrase: &str) -> Result<Self> {
        let mut salt = [0u8; 16];
        rand::fill(&mut salt);
        let mut digest = [0u8; 32];
        Argon2::default()
            .hash_password_into(passphrase.as_bytes(), &salt, &mut digest)
            .map_err(|err| anyhow::anyhow!("hashing passphrase with Argon2id: {err}"))?;
        Ok(Self { salt, digest })
    }

    /// Verifies a candidate passphrase in constant time using Argon2id.
    pub fn verify(&self, candidate: &str) -> bool {
        let mut derived = [0u8; 32];
        if Argon2::default()
            .hash_password_into(candidate.as_bytes(), &self.salt, &mut derived)
            .is_err()
        {
            return false;
        }
        derived.ct_eq(&self.digest).into()
    }
}

#[derive(Debug, Clone)]
pub struct OAuthSettings {
    /// Public HTTPS base URL without trailing slash (e.g. `https://board-mcp.example.com`).
    pub public_url: String,
    /// Argon2id digest of the single-user admin passphrase with a random per-startup salt.
    pub passphrase_hash: PassphraseHash,
    /// Allowed `redirect_uri` prefixes for DCR and authorization requests.
    pub allowed_redirect_prefixes: Vec<String>,
    /// Optional pre-registered static client credentials.
    pub static_client: Option<StaticClient>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProtectedResourceMetadata {
    pub resource: String,
    pub authorization_servers: Vec<String>,
    pub bearer_methods_supported: Vec<&'static str>,
    pub scopes_supported: Vec<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuthorizationServerMetadata {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub registration_endpoint: String,
    pub response_types_supported: Vec<&'static str>,
    pub grant_types_supported: Vec<&'static str>,
    pub code_challenge_methods_supported: Vec<&'static str>,
    pub token_endpoint_auth_methods_supported: Vec<&'static str>,
    pub scopes_supported: Vec<&'static str>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RegisterClientRequest {
    pub redirect_uris: Vec<String>,
    #[serde(default)]
    pub client_name: Option<String>,
    #[serde(default)]
    pub token_endpoint_auth_method: Option<String>,
    #[serde(default)]
    pub grant_types: Option<Vec<String>>,
    #[serde(default)]
    pub response_types: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterClientResponse {
    pub client_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    pub client_id_issued_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_secret_expires_at: Option<i64>,
    pub redirect_uris: Vec<String>,
    pub token_endpoint_auth_method: String,
    pub grant_types: Vec<String>,
    pub response_types: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthorizeQuery {
    pub response_type: String,
    pub client_id: String,
    pub redirect_uri: String,
    pub code_challenge: String,
    pub code_challenge_method: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PendingAuthorization {
    pub request_id: String,
    pub client_id: String,
    pub client_name: String,
    pub redirect_uri: String,
    pub scope: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TokenRequest {
    pub grant_type: String,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub redirect_uri: Option<String>,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub client_secret: Option<String>,
    #[serde(default)]
    pub code_verifier: Option<String>,
    #[serde(default)]
    pub refresh_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub token_type: &'static str,
    pub expires_in: i64,
    pub refresh_token: String,
    pub scope: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OAuthError {
    pub error: &'static str,
    pub error_description: String,
}

impl OAuthError {
    pub fn new(error: &'static str, description: impl Into<String>) -> Self {
        Self {
            error,
            error_description: description.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum RegisterClientError {
    Invalid(OAuthError),
    RateLimited(OAuthError),
    CapacityExceeded(OAuthError),
    ServerError(OAuthError),
}

impl RegisterClientError {
    pub fn oauth_error(&self) -> &OAuthError {
        match self {
            Self::Invalid(err)
            | Self::RateLimited(err)
            | Self::CapacityExceeded(err)
            | Self::ServerError(err) => err,
        }
    }

    pub fn into_oauth_error(self) -> OAuthError {
        match self {
            Self::Invalid(err)
            | Self::RateLimited(err)
            | Self::CapacityExceeded(err)
            | Self::ServerError(err) => err,
        }
    }
}

struct SlidingWindowRateLimiter {
    window: TimeDelta,
    max_per_ip: usize,
    max_global: usize,
    max_tracked_ips: usize,
    global: VecDeque<Timestamp>,
    per_ip: HashMap<String, VecDeque<Timestamp>>,
}

impl SlidingWindowRateLimiter {
    fn new(window_secs: i64, max_per_ip: usize, max_global: usize, max_tracked_ips: usize) -> Self {
        Self {
            window: TimeDelta::seconds(window_secs),
            max_per_ip,
            max_global,
            max_tracked_ips,
            global: VecDeque::new(),
            per_ip: HashMap::new(),
        }
    }

    fn is_limited(&mut self, client_ip: &str, now: Timestamp) -> bool {
        let cutoff = now - self.window;
        while self.global.front().is_some_and(|t| *t <= cutoff) {
            self.global.pop_front();
        }
        if self.global.len() >= self.max_global {
            return true;
        }
        if let Some(entry) = self.per_ip.get_mut(client_ip) {
            while entry.front().is_some_and(|t| *t <= cutoff) {
                entry.pop_front();
            }
            if entry.is_empty() {
                self.per_ip.remove(client_ip);
                return false;
            }
            return entry.len() >= self.max_per_ip;
        }
        false
    }

    fn record(&mut self, client_ip: &str, now: Timestamp) {
        let cutoff = now - self.window;
        while self.global.front().is_some_and(|t| *t <= cutoff) {
            self.global.pop_front();
        }
        self.global.push_back(now);

        self.per_ip.retain(|_, q| {
            while q.front().is_some_and(|t| *t <= cutoff) {
                q.pop_front();
            }
            !q.is_empty()
        });
        if !self.per_ip.contains_key(client_ip)
            && self.per_ip.len() >= self.max_tracked_ips
            && let Some(oldest_key) = self
                .per_ip
                .iter()
                .min_by_key(|(_, q)| q.back().copied())
                .map(|(k, _)| k.clone())
        {
            self.per_ip.remove(&oldest_key);
        }
        if self.max_tracked_ips > 0 {
            self.per_ip
                .entry(client_ip.to_owned())
                .or_default()
                .push_back(now);
        }
    }

    fn check_and_record(&mut self, client_ip: &str, now: Timestamp) -> bool {
        if self.is_limited(client_ip, now) {
            return false;
        }
        self.record(client_ip, now);
        true
    }
}

#[derive(Clone)]
pub struct OAuthStore {
    db: Arc<Mutex<Connection>>,
    settings: OAuthSettings,
    clock: Clock,
    login_failures: Arc<Mutex<SlidingWindowRateLimiter>>,
    dcr_registrations: Arc<Mutex<SlidingWindowRateLimiter>>,
}

impl OAuthStore {
    pub fn open(path: &Path, settings: OAuthSettings, clock: Clock) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening oauth database {}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             CREATE TABLE IF NOT EXISTS oauth_clients (
                 client_id TEXT PRIMARY KEY,
                 client_secret_hash TEXT,
                 auth_method TEXT NOT NULL,
                 client_name TEXT,
                 redirect_uris_json TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS oauth_auth_requests (
                 request_id TEXT PRIMARY KEY,
                 client_id TEXT NOT NULL,
                 redirect_uri TEXT NOT NULL,
                 code_challenge TEXT NOT NULL,
                 state TEXT,
                 scope TEXT NOT NULL,
                 expires_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS oauth_auth_codes (
                 code_hash TEXT PRIMARY KEY,
                 client_id TEXT NOT NULL,
                 redirect_uri TEXT NOT NULL,
                 code_challenge TEXT NOT NULL,
                 scope TEXT NOT NULL,
                 expires_at INTEGER NOT NULL,
                 used_at INTEGER
             );
             CREATE TABLE IF NOT EXISTS oauth_access_tokens (
                 token_hash TEXT PRIMARY KEY,
                 client_id TEXT NOT NULL,
                 scope TEXT NOT NULL,
                 expires_at INTEGER NOT NULL,
                 revoked_at INTEGER
             );
             CREATE TABLE IF NOT EXISTS oauth_refresh_tokens (
                 token_hash TEXT PRIMARY KEY,
                 client_id TEXT NOT NULL,
                 scope TEXT NOT NULL,
                 expires_at INTEGER NOT NULL,
                 revoked_at INTEGER
             );
             CREATE INDEX IF NOT EXISTS idx_oauth_clients_created_at
                 ON oauth_clients(created_at);
             CREATE INDEX IF NOT EXISTS idx_oauth_access_tokens_client_id
                 ON oauth_access_tokens(client_id);
             CREATE INDEX IF NOT EXISTS idx_oauth_refresh_tokens_client_id
                 ON oauth_refresh_tokens(client_id);
             CREATE INDEX IF NOT EXISTS idx_oauth_auth_requests_client_id
                 ON oauth_auth_requests(client_id);
             CREATE INDEX IF NOT EXISTS idx_oauth_auth_codes_client_id
                 ON oauth_auth_codes(client_id);",
        )
        .context("initializing oauth schema")?;

        Ok(Self {
            db: Arc::new(Mutex::new(conn)),
            settings,
            clock,
            login_failures: Arc::new(Mutex::new(SlidingWindowRateLimiter::new(
                LOGIN_FAILURE_WINDOW_SECS,
                MAX_LOGIN_FAILURES_PER_WINDOW,
                MAX_GLOBAL_LOGIN_FAILURES_PER_WINDOW,
                MAX_TRACKED_FAILURE_IPS,
            ))),
            dcr_registrations: Arc::new(Mutex::new(SlidingWindowRateLimiter::new(
                DCR_RATE_LIMIT_WINDOW_SECS,
                MAX_DCR_PER_IP_PER_WINDOW,
                MAX_GLOBAL_DCR_PER_WINDOW,
                MAX_TRACKED_DCR_IPS,
            ))),
        })
    }

    pub fn public_url(&self) -> &str {
        &self.settings.public_url
    }

    pub fn protected_resource_metadata(&self) -> ProtectedResourceMetadata {
        let base = self.settings.public_url.trim_end_matches('/');
        ProtectedResourceMetadata {
            resource: format!("{base}/mcp"),
            authorization_servers: vec![base.to_owned()],
            bearer_methods_supported: vec!["header"],
            scopes_supported: vec![DEFAULT_SCOPE],
        }
    }

    pub fn authorization_server_metadata(&self) -> AuthorizationServerMetadata {
        let base = self.settings.public_url.trim_end_matches('/');
        AuthorizationServerMetadata {
            issuer: base.to_owned(),
            authorization_endpoint: format!("{base}/oauth/authorize"),
            token_endpoint: format!("{base}/oauth/token"),
            registration_endpoint: format!("{base}/oauth/register"),
            response_types_supported: vec!["code"],
            grant_types_supported: vec!["authorization_code", "refresh_token"],
            code_challenge_methods_supported: vec!["S256"],
            token_endpoint_auth_methods_supported: vec![
                "none",
                "client_secret_post",
                "client_secret_basic",
            ],
            scopes_supported: vec![DEFAULT_SCOPE],
        }
    }

    pub fn www_authenticate_header(&self) -> String {
        let base = self.settings.public_url.trim_end_matches('/');
        format!(
            "Bearer resource_metadata=\"{base}/.well-known/oauth-protected-resource\", \
             scope=\"{DEFAULT_SCOPE}\""
        )
    }

    pub fn register_client(
        &self,
        req: RegisterClientRequest,
        client_ip: &str,
    ) -> std::result::Result<RegisterClientResponse, RegisterClientError> {
        let now_ts = (self.clock)();
        let now = now_ts.timestamp();
        if !self.check_and_record_dcr_attempt(client_ip, now_ts) {
            return Err(RegisterClientError::RateLimited(OAuthError::new(
                "temporarily_unavailable",
                "too many client registration requests; try again later",
            )));
        }

        if req.redirect_uris.is_empty() || req.redirect_uris.len() > MAX_REDIRECT_URIS_PER_CLIENT {
            return Err(RegisterClientError::Invalid(OAuthError::new(
                "invalid_redirect_uri",
                format!(
                    "redirect_uris must contain between 1 and {MAX_REDIRECT_URIS_PER_CLIENT} URIs"
                ),
            )));
        }
        for uri in &req.redirect_uris {
            self.validate_redirect_uri(uri)
                .map_err(RegisterClientError::Invalid)?;
        }
        let auth_method = req
            .token_endpoint_auth_method
            .unwrap_or_else(|| "none".to_owned());
        if !matches!(
            auth_method.as_str(),
            "none" | "client_secret_post" | "client_secret_basic"
        ) {
            return Err(RegisterClientError::Invalid(OAuthError::new(
                "invalid_client_metadata",
                format!("unsupported token_endpoint_auth_method: {auth_method}"),
            )));
        }
        if let Some(ref grants) = req.grant_types
            && grants
                .iter()
                .any(|g| !matches!(g.as_str(), "authorization_code" | "refresh_token"))
        {
            return Err(RegisterClientError::Invalid(OAuthError::new(
                "invalid_client_metadata",
                "only authorization_code and refresh_token grant types are supported",
            )));
        }
        if let Some(ref resp) = req.response_types
            && resp.iter().any(|r| r != "code")
        {
            return Err(RegisterClientError::Invalid(OAuthError::new(
                "invalid_client_metadata",
                "only response_type=code is supported",
            )));
        }
        let client_name = req.client_name.map(|n| {
            n.trim()
                .chars()
                .take(MAX_CLIENT_NAME_BYTES)
                .collect::<String>()
        });

        let client_id = format!("dcr_{}", random_token::<16>());
        let (client_secret, client_secret_hash, secret_expires) = if auth_method == "none" {
            (None, None, None)
        } else {
            let secret = random_token::<32>();
            let hash = sha256_hex(&secret);
            (Some(secret), Some(hash), Some(0))
        };
        let redirect_uris_json = serde_json::to_string(&req.redirect_uris).map_err(|e| {
            RegisterClientError::ServerError(OAuthError::new(
                "server_error",
                format!("serializing URIs: {e}"),
            ))
        })?;

        let static_client_id = self
            .settings
            .static_client
            .as_ref()
            .map(|c| c.client_id.as_str());

        let mut db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tx = db.transaction().map_err(|e| {
            RegisterClientError::ServerError(OAuthError::new(
                "server_error",
                format!("starting client registration tx: {e}"),
            ))
        })?;

        let pruned = prune_stale_clients(&tx, now, static_client_id).map_err(|e| {
            RegisterClientError::ServerError(OAuthError::new(
                "server_error",
                format!("pruning stale clients: {e}"),
            ))
        })?;
        if pruned > 0 {
            tracing::debug!(pruned, "pruned stale unused OAuth DCR clients");
        }

        let current_clients: i64 = tx
            .query_row("SELECT COUNT(*) FROM oauth_clients", [], |r| r.get(0))
            .map_err(|e| {
                RegisterClientError::ServerError(OAuthError::new(
                    "server_error",
                    format!("counting clients: {e}"),
                ))
            })?;
        if current_clients >= MAX_OAUTH_CLIENTS as i64 {
            let _ = tx.commit();
            return Err(RegisterClientError::CapacityExceeded(OAuthError::new(
                "temporarily_unavailable",
                format!(
                    "maximum number of registered OAuth clients ({MAX_OAUTH_CLIENTS}) reached; try again later"
                ),
            )));
        }

        tx.execute(
            "INSERT INTO oauth_clients \
             (client_id, client_secret_hash, auth_method, client_name, redirect_uris_json, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                &client_id,
                &client_secret_hash,
                &auth_method,
                &client_name,
                &redirect_uris_json,
                now
            ],
        )
        .map_err(|e| {
            RegisterClientError::ServerError(OAuthError::new(
                "server_error",
                format!("saving client: {e}"),
            ))
        })?;
        tx.commit().map_err(|e| {
            RegisterClientError::ServerError(OAuthError::new(
                "server_error",
                format!("committing client registration: {e}"),
            ))
        })?;

        Ok(RegisterClientResponse {
            client_id,
            client_secret,
            client_id_issued_at: now,
            client_secret_expires_at: secret_expires,
            redirect_uris: req.redirect_uris,
            token_endpoint_auth_method: auth_method,
            grant_types: vec!["authorization_code".into(), "refresh_token".into()],
            response_types: vec!["code".into()],
            client_name,
        })
    }

    pub fn begin_authorize(
        &self,
        query: &AuthorizeQuery,
    ) -> std::result::Result<PendingAuthorization, OAuthError> {
        if query.response_type != "code" {
            return Err(OAuthError::new(
                "unsupported_response_type",
                "response_type must be code",
            ));
        }
        if query.code_challenge_method != "S256" {
            return Err(OAuthError::new(
                "invalid_request",
                "code_challenge_method must be S256 (PKCE is required)",
            ));
        }
        if !is_valid_pkce_challenge(&query.code_challenge) {
            return Err(OAuthError::new(
                "invalid_request",
                "code_challenge must be a valid base64url S256 digest",
            ));
        }
        if let Some(ref state) = query.state
            && state.len() > MAX_STATE_BYTES
        {
            return Err(OAuthError::new(
                "invalid_request",
                format!("state exceeds {MAX_STATE_BYTES} bytes"),
            ));
        }
        self.validate_redirect_uri(&query.redirect_uri)?;

        let client_name = self.verify_client_redirect(&query.client_id, &query.redirect_uri)?;
        let scope = sanitize_scope(query.scope.as_deref())?;
        let request_id = random_token::<24>();
        let now = (self.clock)().timestamp();
        let expires_at = now + AUTH_REQUEST_TTL_SECS;

        let db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = db.execute(
            "DELETE FROM oauth_auth_requests WHERE expires_at <= ?1",
            [now],
        );
        db.execute(
            "INSERT INTO oauth_auth_requests \
             (request_id, client_id, redirect_uri, code_challenge, state, scope, expires_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                &request_id,
                &query.client_id,
                &query.redirect_uri,
                &query.code_challenge,
                &query.state,
                &scope,
                expires_at
            ],
        )
        .map_err(|e| OAuthError::new("server_error", format!("saving auth request: {e}")))?;

        Ok(PendingAuthorization {
            request_id,
            client_id: query.client_id.clone(),
            client_name,
            redirect_uri: query.redirect_uri.clone(),
            scope,
        })
    }

    /// Completes the single-user passphrase consent form and returns the redirect URL
    /// containing `?code=...&state=...` (or `?error=access_denied...` if `approve` is false).
    pub fn complete_authorize(
        &self,
        request_id: &str,
        passphrase: &str,
        approve: bool,
        client_ip: &str,
    ) -> std::result::Result<String, AuthorizeFormError> {
        let now_ts = (self.clock)();
        let now = now_ts.timestamp();

        if !approve {
            let req = self.take_auth_request(request_id, now)?;
            return build_redirect(
                &req.redirect_uri,
                &[("error", "access_denied")],
                req.state.as_deref(),
            )
            .map_err(|e| AuthorizeFormError::Invalid(e.to_string()));
        }

        if self.is_rate_limited(client_ip, now_ts) {
            return Err(AuthorizeFormError::RateLimited);
        }

        let pending = self.peek_auth_request(request_id, now)?;

        if !self.settings.passphrase_hash.verify(passphrase) {
            self.record_login_failure(client_ip, now_ts);
            return Err(AuthorizeFormError::BadPassphrase(pending));
        }

        let req = self.take_auth_request(request_id, now)?;
        let code = random_token::<32>();
        let code_hash = sha256_hex(&code);
        let code_expires = now + AUTH_CODE_TTL_SECS;

        let db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        db.execute(
            "INSERT INTO oauth_auth_codes \
             (code_hash, client_id, redirect_uri, code_challenge, scope, expires_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                &code_hash,
                &req.client_id,
                &req.redirect_uri,
                &req.code_challenge,
                &req.scope,
                code_expires
            ],
        )
        .map_err(|e| AuthorizeFormError::Invalid(format!("saving auth code: {e}")))?;

        build_redirect(&req.redirect_uri, &[("code", &code)], req.state.as_deref())
            .map_err(|e| AuthorizeFormError::Invalid(e.to_string()))
    }

    pub fn exchange_token(
        &self,
        req: &TokenRequest,
        basic_auth: Option<&str>,
    ) -> std::result::Result<TokenResponse, OAuthError> {
        let (basic_id, basic_secret) = parse_basic_auth(basic_auth)?;
        let client_id = req
            .client_id
            .as_deref()
            .or(basic_id.as_deref())
            .ok_or_else(|| OAuthError::new("invalid_client", "client_id is required"))?;
        let client_secret = req.client_secret.as_deref().or(basic_secret.as_deref());

        self.verify_client_credentials(client_id, client_secret)?;

        match req.grant_type.as_str() {
            "authorization_code" => self.exchange_auth_code(client_id, req),
            "refresh_token" => self.exchange_refresh_token(client_id, req),
            other => Err(OAuthError::new(
                "unsupported_grant_type",
                format!("unsupported grant_type: {other}"),
            )),
        }
    }

    pub fn verify_access_token(&self, token: &str) -> bool {
        if token.is_empty() || token.len() > 512 {
            return false;
        }
        let hash = sha256_hex(token);
        let now = (self.clock)().timestamp();
        let db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        db.query_row(
            "SELECT 1 FROM oauth_access_tokens \
             WHERE token_hash = ?1 AND revoked_at IS NULL AND expires_at > ?2",
            params![&hash, now],
            |_| Ok(()),
        )
        .optional()
        .ok()
        .flatten()
        .is_some()
    }

    fn exchange_auth_code(
        &self,
        client_id: &str,
        req: &TokenRequest,
    ) -> std::result::Result<TokenResponse, OAuthError> {
        let code = req
            .code
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| OAuthError::new("invalid_request", "code is required"))?;
        let redirect_uri = req
            .redirect_uri
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| OAuthError::new("invalid_request", "redirect_uri is required"))?;
        let verifier = req
            .code_verifier
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| OAuthError::new("invalid_request", "code_verifier is required"))?;

        let code_hash = sha256_hex(code);
        let now = (self.clock)().timestamp();
        let mut db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tx = db
            .transaction()
            .map_err(|e| OAuthError::new("server_error", format!("starting tx: {e}")))?;
        let row: Option<(String, String, String, String, i64, Option<i64>)> = tx
            .query_row(
                "SELECT client_id, redirect_uri, code_challenge, scope, expires_at, used_at \
                 FROM oauth_auth_codes WHERE code_hash = ?1",
                [&code_hash],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| OAuthError::new("server_error", format!("reading code: {e}")))?;

        let Some((stored_client, stored_redirect, stored_challenge, scope, expires_at, used_at)) =
            row
        else {
            return Err(OAuthError::new(
                "invalid_grant",
                "unknown authorization code",
            ));
        };
        if used_at.is_some() || expires_at <= now {
            return Err(OAuthError::new(
                "invalid_grant",
                "authorization code expired or already used",
            ));
        }
        if stored_client != client_id || stored_redirect != redirect_uri {
            return Err(OAuthError::new(
                "invalid_grant",
                "authorization code client or redirect_uri mismatch",
            ));
        }
        if !verify_pkce_s256(verifier, &stored_challenge) {
            return Err(OAuthError::new("invalid_grant", "PKCE verification failed"));
        }

        tx.execute(
            "UPDATE oauth_auth_codes SET used_at = ?1 WHERE code_hash = ?2",
            params![now, &code_hash],
        )
        .map_err(|e| OAuthError::new("server_error", format!("marking code used: {e}")))?;

        let resp = issue_tokens(&tx, client_id, &scope, now)?;
        tx.commit()
            .map_err(|e| OAuthError::new("server_error", format!("committing token tx: {e}")))?;
        Ok(resp)
    }

    fn exchange_refresh_token(
        &self,
        client_id: &str,
        req: &TokenRequest,
    ) -> std::result::Result<TokenResponse, OAuthError> {
        let refresh = req
            .refresh_token
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| OAuthError::new("invalid_request", "refresh_token is required"))?;

        let hash = sha256_hex(refresh);
        let now = (self.clock)().timestamp();
        let mut db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tx = db
            .transaction()
            .map_err(|e| OAuthError::new("server_error", format!("starting tx: {e}")))?;
        let row: Option<(String, String, i64, Option<i64>)> = tx
            .query_row(
                "SELECT client_id, scope, expires_at, revoked_at \
                 FROM oauth_refresh_tokens WHERE token_hash = ?1",
                [&hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(|e| OAuthError::new("server_error", format!("reading refresh token: {e}")))?;

        let Some((stored_client, scope, expires_at, revoked_at)) = row else {
            return Err(OAuthError::new("invalid_grant", "unknown refresh token"));
        };
        if revoked_at.is_some() || expires_at <= now || stored_client != client_id {
            return Err(OAuthError::new(
                "invalid_grant",
                "refresh token expired, revoked, or client mismatch",
            ));
        }

        // Rotate refresh token atomically.
        tx.execute(
            "UPDATE oauth_refresh_tokens SET revoked_at = ?1 WHERE token_hash = ?2",
            params![now, &hash],
        )
        .map_err(|e| OAuthError::new("server_error", format!("rotating refresh token: {e}")))?;

        let resp = issue_tokens(&tx, client_id, &scope, now)?;
        tx.commit()
            .map_err(|e| OAuthError::new("server_error", format!("committing refresh tx: {e}")))?;
        Ok(resp)
    }

    fn validate_redirect_uri(&self, uri: &str) -> std::result::Result<(), OAuthError> {
        if uri.is_empty() || uri.len() > MAX_REDIRECT_URI_BYTES {
            return Err(OAuthError::new(
                "invalid_redirect_uri",
                "redirect_uri is empty or too long",
            ));
        }
        if uri.contains('\\') || uri.contains("..") {
            return Err(OAuthError::new(
                "invalid_redirect_uri",
                "redirect_uri must not contain path traversal or backslashes",
            ));
        }
        let parsed = Url::parse(uri).map_err(|_| {
            OAuthError::new("invalid_redirect_uri", "redirect_uri is not a valid URL")
        })?;
        if parsed.fragment().is_some() {
            return Err(OAuthError::new(
                "invalid_redirect_uri",
                "redirect_uri must not contain a fragment",
            ));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(OAuthError::new(
                "invalid_redirect_uri",
                "redirect_uri must not contain userinfo",
            ));
        }
        let allowed = self
            .settings
            .allowed_redirect_prefixes
            .iter()
            .any(|prefix| {
                let Ok(prefix_url) = Url::parse(prefix) else {
                    return false;
                };
                if parsed.scheme() != prefix_url.scheme()
                    || parsed.host_str() != prefix_url.host_str()
                    || parsed.port_or_known_default() != prefix_url.port_or_known_default()
                {
                    return false;
                }
                let p_path = prefix_url.path();
                let u_path = parsed.path();
                if p_path.ends_with('/') {
                    u_path.starts_with(p_path)
                } else {
                    u_path == p_path
                        || u_path
                            .strip_prefix(p_path)
                            .is_some_and(|rest| rest.starts_with('/'))
                }
            });
        if !allowed {
            return Err(OAuthError::new(
                "invalid_redirect_uri",
                "redirect_uri is not in the server's allowed_redirect_prefixes",
            ));
        }
        Ok(())
    }

    fn verify_client_redirect(
        &self,
        client_id: &str,
        redirect_uri: &str,
    ) -> std::result::Result<String, OAuthError> {
        if let Some(ref static_client) = self.settings.static_client
            && constant_time_str_eq(client_id, &static_client.client_id)
        {
            return Ok("Configured OAuth Client".to_owned());
        }
        let db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let row: Option<(Option<String>, String)> = db
            .query_row(
                "SELECT client_name, redirect_uris_json FROM oauth_clients WHERE client_id = ?1",
                [client_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| OAuthError::new("server_error", format!("reading client: {e}")))?;
        let Some((name, uris_json)) = row else {
            return Err(OAuthError::new("invalid_client", "unknown client_id"));
        };
        let uris: Vec<String> = serde_json::from_str(&uris_json)
            .map_err(|e| OAuthError::new("server_error", format!("parsing client URIs: {e}")))?;
        if !uris.iter().any(|u| u == redirect_uri) {
            return Err(OAuthError::new(
                "invalid_redirect_uri",
                "redirect_uri does not match registered client",
            ));
        }
        Ok(name.unwrap_or_else(|| client_id.to_owned()))
    }

    fn verify_client_credentials(
        &self,
        client_id: &str,
        client_secret: Option<&str>,
    ) -> std::result::Result<(), OAuthError> {
        if let Some(ref static_client) = self.settings.static_client
            && constant_time_str_eq(client_id, &static_client.client_id)
        {
            let Some(secret) = client_secret else {
                return Err(OAuthError::new(
                    "invalid_client",
                    "client_secret is required for this client",
                ));
            };
            if constant_time_str_eq(secret, &static_client.client_secret) {
                return Ok(());
            }
            return Err(OAuthError::new("invalid_client", "invalid client_secret"));
        }

        let db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let row: Option<(Option<String>, String)> = db
            .query_row(
                "SELECT client_secret_hash, auth_method FROM oauth_clients WHERE client_id = ?1",
                [client_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| OAuthError::new("server_error", format!("reading client: {e}")))?;
        let Some((secret_hash, auth_method)) = row else {
            return Err(OAuthError::new("invalid_client", "unknown client_id"));
        };
        if auth_method == "none" {
            return Ok(());
        }
        let Some(expected_hash) = secret_hash else {
            return Err(OAuthError::new("invalid_client", "client secret missing"));
        };
        let Some(secret) = client_secret else {
            return Err(OAuthError::new(
                "invalid_client",
                "client_secret is required for this client",
            ));
        };
        if constant_time_str_eq(&sha256_hex(secret), &expected_hash) {
            Ok(())
        } else {
            Err(OAuthError::new("invalid_client", "invalid client_secret"))
        }
    }

    fn peek_auth_request(
        &self,
        request_id: &str,
        now: i64,
    ) -> std::result::Result<PendingAuthorization, AuthorizeFormError> {
        let db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let row: Option<(String, String, String, i64)> = db
            .query_row(
                "SELECT client_id, redirect_uri, scope, expires_at \
                 FROM oauth_auth_requests WHERE request_id = ?1",
                [request_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(|e| AuthorizeFormError::Invalid(format!("reading auth request: {e}")))?;
        let Some((client_id, redirect_uri, scope, expires_at)) = row else {
            return Err(AuthorizeFormError::Expired);
        };
        if expires_at <= now {
            return Err(AuthorizeFormError::Expired);
        }
        Ok(PendingAuthorization {
            request_id: request_id.to_owned(),
            client_name: client_id.clone(),
            client_id,
            redirect_uri,
            scope,
        })
    }

    fn take_auth_request(
        &self,
        request_id: &str,
        now: i64,
    ) -> std::result::Result<StoredAuthRequest, AuthorizeFormError> {
        let mut db = self
            .db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tx = db
            .transaction()
            .map_err(|e| AuthorizeFormError::Invalid(format!("starting tx: {e}")))?;
        let row: Option<StoredAuthRequest> = tx
            .query_row(
                "SELECT client_id, redirect_uri, code_challenge, state, scope, expires_at \
                 FROM oauth_auth_requests WHERE request_id = ?1",
                [request_id],
                |r| {
                    Ok(StoredAuthRequest {
                        client_id: r.get(0)?,
                        redirect_uri: r.get(1)?,
                        code_challenge: r.get(2)?,
                        state: r.get(3)?,
                        scope: r.get(4)?,
                        expires_at: r.get(5)?,
                    })
                },
            )
            .optional()
            .map_err(|e| AuthorizeFormError::Invalid(format!("reading auth request: {e}")))?;
        let Some(req) = row else {
            return Err(AuthorizeFormError::Expired);
        };
        tx.execute(
            "DELETE FROM oauth_auth_requests WHERE request_id = ?1",
            [request_id],
        )
        .map_err(|e| AuthorizeFormError::Invalid(format!("consuming auth request: {e}")))?;
        tx.commit()
            .map_err(|e| AuthorizeFormError::Invalid(format!("committing auth request: {e}")))?;
        if req.expires_at <= now {
            return Err(AuthorizeFormError::Expired);
        }
        Ok(req)
    }

    fn is_rate_limited(&self, client_ip: &str, now: Timestamp) -> bool {
        let mut tracker = self
            .login_failures
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tracker.is_limited(client_ip, now)
    }

    fn record_login_failure(&self, client_ip: &str, now: Timestamp) {
        let mut tracker = self
            .login_failures
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tracker.record(client_ip, now);
    }

    fn check_and_record_dcr_attempt(&self, client_ip: &str, now: Timestamp) -> bool {
        let mut tracker = self
            .dcr_registrations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tracker.check_and_record(client_ip, now)
    }
}

fn prune_stale_clients(
    tx: &rusqlite::Transaction<'_>,
    now: i64,
    static_client_id: Option<&str>,
) -> rusqlite::Result<usize> {
    let stale_cutoff = now.saturating_sub(STALE_DCR_CLIENT_TTL_SECS);
    tx.execute(
        "DELETE FROM oauth_clients \
         WHERE created_at <= ?1 \
           AND (?3 IS NULL OR client_id != ?3) \
           AND NOT EXISTS ( \
               SELECT 1 FROM oauth_access_tokens t \
               WHERE t.client_id = oauth_clients.client_id \
                 AND t.revoked_at IS NULL \
                 AND t.expires_at > ?2 \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM oauth_refresh_tokens t \
               WHERE t.client_id = oauth_clients.client_id \
                 AND t.revoked_at IS NULL \
                 AND t.expires_at > ?2 \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM oauth_auth_requests r \
               WHERE r.client_id = oauth_clients.client_id \
                 AND r.expires_at > ?2 \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM oauth_auth_codes c \
               WHERE c.client_id = oauth_clients.client_id \
                 AND c.used_at IS NULL \
                 AND c.expires_at > ?2 \
           )",
        params![stale_cutoff, now, static_client_id],
    )
}

#[derive(Debug)]
struct StoredAuthRequest {
    client_id: String,
    redirect_uri: String,
    code_challenge: String,
    state: Option<String>,
    scope: String,
    expires_at: i64,
}

#[derive(Debug)]
pub enum AuthorizeFormError {
    Expired,
    RateLimited,
    BadPassphrase(PendingAuthorization),
    Invalid(String),
}

fn issue_tokens(
    tx: &rusqlite::Transaction<'_>,
    client_id: &str,
    scope: &str,
    now: i64,
) -> std::result::Result<TokenResponse, OAuthError> {
    let access_token = format!("ab_at_{}", random_token::<32>());
    let refresh_token = format!("ab_rt_{}", random_token::<32>());
    let access_hash = sha256_hex(&access_token);
    let refresh_hash = sha256_hex(&refresh_token);

    tx.execute(
        "INSERT INTO oauth_access_tokens (token_hash, client_id, scope, expires_at) \
         VALUES (?1, ?2, ?3, ?4)",
        params![&access_hash, client_id, scope, now + ACCESS_TOKEN_TTL_SECS],
    )
    .map_err(|e| OAuthError::new("server_error", format!("saving access token: {e}")))?;

    tx.execute(
        "INSERT INTO oauth_refresh_tokens (token_hash, client_id, scope, expires_at) \
         VALUES (?1, ?2, ?3, ?4)",
        params![
            &refresh_hash,
            client_id,
            scope,
            now + REFRESH_TOKEN_TTL_SECS
        ],
    )
    .map_err(|e| OAuthError::new("server_error", format!("saving refresh token: {e}")))?;

    Ok(TokenResponse {
        access_token,
        token_type: "Bearer",
        expires_in: ACCESS_TOKEN_TTL_SECS,
        refresh_token,
        scope: scope.to_owned(),
    })
}

fn build_redirect(base: &str, params: &[(&str, &str)], state: Option<&str>) -> Result<String> {
    let mut url = Url::parse(base).context("parsing redirect_uri")?;
    {
        let mut qp = url.query_pairs_mut();
        for (k, v) in params {
            qp.append_pair(k, v);
        }
        if let Some(state) = state {
            qp.append_pair("state", state);
        }
    }
    Ok(url.into())
}

fn sanitize_scope(scope: Option<&str>) -> std::result::Result<String, OAuthError> {
    let Some(scope) = scope.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(DEFAULT_SCOPE.to_owned());
    };
    if scope.len() > MAX_SCOPE_BYTES {
        return Err(OAuthError::new("invalid_scope", "scope is too long"));
    }
    Ok(scope.to_owned())
}

fn is_valid_pkce_challenge(challenge: &str) -> bool {
    (43..=128).contains(&challenge.len())
        && challenge
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

pub fn verify_pkce_s256(verifier: &str, expected_challenge: &str) -> bool {
    if !(43..=128).contains(&verifier.len())
        || !verifier
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
    {
        return false;
    }
    let digest = Sha256::digest(verifier.as_bytes());
    let computed = URL_SAFE_NO_PAD.encode(digest);
    constant_time_str_eq(&computed, expected_challenge)
}

fn parse_basic_auth(
    header: Option<&str>,
) -> std::result::Result<(Option<String>, Option<String>), OAuthError> {
    let Some(header) = header else {
        return Ok((None, None));
    };
    let Some(encoded) = header
        .strip_prefix("Basic ")
        .or_else(|| header.strip_prefix("basic "))
    else {
        return Ok((None, None));
    };
    let bytes = STANDARD
        .decode(encoded.trim())
        .map_err(|_| OAuthError::new("invalid_client", "malformed Basic authorization header"))?;
    let decoded = String::from_utf8(bytes)
        .map_err(|_| OAuthError::new("invalid_client", "Basic credentials must be UTF-8"))?;
    let Some((id, secret)) = decoded.split_once(':') else {
        return Err(OAuthError::new(
            "invalid_client",
            "Basic credentials must be client_id:client_secret",
        ));
    };
    let decode_form = |raw: &str| -> String {
        url::form_urlencoded::parse(format!("v={raw}").as_bytes())
            .next()
            .map(|(_, v)| v.into_owned())
            .unwrap_or_else(|| raw.to_owned())
    };
    Ok((Some(decode_form(id)), Some(decode_form(secret))))
}

fn sha256_hex(input: &str) -> String {
    hex(&Sha256::digest(input.as_bytes()))
}

fn random_token<const N: usize>() -> String {
    let mut bytes = [0u8; N];
    rand::fill(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn hmac_sha256(key: &[u8; 32], input: &[u8]) -> [u8; 32] {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC accepts 32-byte key");
    mac.update(input);
    mac.finalize().into_bytes().into()
}

fn constant_time_str_eq(a: &str, b: &str) -> bool {
    static KEY: OnceLock<[u8; 32]> = OnceLock::new();
    let key = KEY.get_or_init(|| {
        let mut k = [0u8; 32];
        rand::fill(&mut k);
        k
    });
    let mac_a = hmac_sha256(key, a.as_bytes());
    let mac_b = hmac_sha256(key, b.as_bytes());
    let macs_eq = mac_a.ct_eq(&mac_b);
    let lens_eq = (a.len() as u64).ct_eq(&(b.len() as u64));
    bool::from(macs_eq & lens_eq) && bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

pub fn render_authorize_html(
    pending: &PendingAuthorization,
    error_message: Option<&str>,
) -> String {
    let client_name = escape_html(&pending.client_name);
    let redirect_host = Url::parse(&pending.redirect_uri)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_else(|| "unknown".to_owned());
    let redirect_host = escape_html(&redirect_host);
    let scope = escape_html(&pending.scope);
    let request_id = escape_html(&pending.request_id);
    let err_html = error_message
        .map(|m| format!(r#"<p class="err">{}</p>"#, escape_html(m)))
        .unwrap_or_default();

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Authorize agent-board MCP</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; max-width: 28rem; margin: 3rem auto; padding: 0 1.25rem; background: #0f1115; color: #e6e8ec; }}
  .card {{ background: #181c24; border: 1px solid #2b3140; border-radius: 12px; padding: 1.5rem; }}
  h1 {{ font-size: 1.25rem; margin: 0 0 0.75rem; }}
  p {{ color: #aeb6c7; line-height: 1.45; font-size: 0.95rem; }}
  code {{ background: #232938; padding: 0.1rem 0.35rem; border-radius: 4px; color: #e6e8ec; }}
  label {{ display: block; margin: 1rem 0 0.35rem; font-weight: 600; font-size: 0.9rem; }}
  input[type=password] {{ width: 100%; box-sizing: border-box; padding: 0.65rem 0.75rem; border-radius: 8px; border: 1px solid #394256; background: #0f1115; color: #e6e8ec; font-size: 1rem; }}
  .actions {{ display: flex; gap: 0.75rem; margin-top: 1.25rem; }}
  button {{ flex: 1; padding: 0.7rem 1rem; border-radius: 8px; border: 0; font-weight: 600; font-size: 0.95rem; cursor: pointer; }}
  .allow {{ background: #4f8cff; color: #0b1020; }}
  .deny {{ background: #2a3142; color: #d5dce8; }}
  .err {{ background: #3c1820; border: 1px solid #8a2c3e; color: #ffb4c2; padding: 0.65rem 0.75rem; border-radius: 8px; }}
</style>
</head>
<body>
  <div class="card">
    <h1>Authorize agent-board MCP</h1>
    <p>Client <code>{client_name}</code> wants access to manage your agent-board fleet (scope <code>{scope}</code>) and will redirect back to <code>{redirect_host}</code>.</p>
    {err_html}
    <form method="post" action="/oauth/authorize">
      <input type="hidden" name="request_id" value="{request_id}">
      <label for="passphrase">Admin passphrase</label>
      <input id="passphrase" name="passphrase" type="password" autocomplete="current-password" required autofocus>
      <div class="actions">
        <button class="deny" type="submit" name="decision" value="deny" formnovalidate>Deny</button>
        <button class="allow" type="submit" name="decision" value="approve">Authorize</button>
      </div>
    </form>
  </div>
</body>
</html>"#
    )
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

pub fn validate_public_url(raw: &str) -> Result<Url> {
    let parsed = Url::parse(raw).with_context(|| format!("invalid public_url {raw:?}"))?;
    if !matches!(parsed.scheme(), "https" | "http") || parsed.host_str().is_none() {
        bail!("public_url must be an http(s) URL with a host");
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use chrono::{TimeDelta, Utc};
    use sha2::{Digest, Sha256};

    use super::{
        ACCESS_TOKEN_TTL_SECS, AUTH_REQUEST_TTL_SECS, AuthorizeFormError, AuthorizeQuery, Clock,
        DCR_RATE_LIMIT_WINDOW_SECS, MAX_DCR_PER_IP_PER_WINDOW, MAX_GLOBAL_DCR_PER_WINDOW,
        MAX_GLOBAL_LOGIN_FAILURES_PER_WINDOW, MAX_OAUTH_CLIENTS, MAX_TRACKED_DCR_IPS,
        OAuthSettings, OAuthStore, PassphraseHash, REFRESH_TOKEN_TTL_SECS, RegisterClientError,
        RegisterClientRequest, STALE_DCR_CLIENT_TTL_SECS, SlidingWindowRateLimiter, StaticClient,
        TokenRequest, constant_time_str_eq,
    };

    const TEST_PASSPHRASE: &str = "correct-horse-battery-staple-99";
    const TEST_REDIRECT_URI: &str = "https://oauth-redirect.googleusercontent.com/r/unit-test";

    fn test_store() -> (
        OAuthStore,
        Arc<Mutex<board_proto::Timestamp>>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let now = Arc::new(Mutex::new(Utc::now()));
        let clock_ref = now.clone();
        let clock: Clock = Arc::new(move || *clock_ref.lock().unwrap());
        let store = OAuthStore::open(
            &dir.path().join("oauth.db"),
            OAuthSettings {
                public_url: "https://board-mcp.example.com".to_owned(),
                passphrase_hash: PassphraseHash::from_passphrase(TEST_PASSPHRASE).unwrap(),
                allowed_redirect_prefixes: vec![
                    "https://oauth-redirect.googleusercontent.com/r/".to_owned(),
                ],
                static_client: Some(StaticClient {
                    client_id: "static-client".to_owned(),
                    client_secret: "static-secret".to_owned(),
                }),
            },
            clock,
        )
        .unwrap();
        (store, now, dir)
    }

    fn begin_test_auth(store: &OAuthStore) -> super::PendingAuthorization {
        let verifier = "oauth_unit_test_pkce_verifier_0123456789_abcdefghijklmnop";
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        store
            .begin_authorize(&AuthorizeQuery {
                response_type: "code".to_owned(),
                client_id: "static-client".to_owned(),
                redirect_uri: TEST_REDIRECT_URI.to_owned(),
                code_challenge: challenge,
                code_challenge_method: "S256".to_owned(),
                state: Some("test-state".to_owned()),
                scope: None,
            })
            .unwrap()
    }

    #[test]
    fn passphrase_hash_uses_random_salt_verifies_and_redacts_debug() {
        let pass = "correct-horse-battery-staple-99";
        let h1 = PassphraseHash::from_passphrase(pass).unwrap();
        let h2 = PassphraseHash::from_passphrase(pass).unwrap();

        assert_ne!(h1.salt, h2.salt, "each startup must generate a fresh salt");
        assert_ne!(
            h1.digest, h2.digest,
            "distinct salts must yield distinct digests"
        );

        assert!(h1.verify(pass));
        assert!(h2.verify(pass));
        assert!(!h1.verify("wrong-passphrase"));
        assert!(!h1.verify("correct-horse-battery-staple-9"));
        assert!(!h1.verify("correct-horse-battery-staple-990"));
        assert!(!h1.verify(""));

        let dbg = format!("{h1:?}");
        assert!(dbg == "PassphraseHash([REDACTED])");
    }

    #[test]
    fn constant_time_str_eq_matches_exact_strings_only() {
        assert!(constant_time_str_eq("", ""));
        assert!(constant_time_str_eq("secret-value", "secret-value"));
        assert!(constant_time_str_eq("héllo-🔐", "héllo-🔐"));
        assert!(!constant_time_str_eq("secret-value", "secret-valuE"));
        assert!(!constant_time_str_eq("secret", "secret-longer"));
        assert!(!constant_time_str_eq("secret-longer", "secret"));
        assert!(!constant_time_str_eq("", "a"));
    }

    fn authorize_form_error_variant(err: &AuthorizeFormError) -> &'static str {
        match err {
            AuthorizeFormError::Expired => "Expired",
            AuthorizeFormError::RateLimited => "RateLimited",
            AuthorizeFormError::BadPassphrase(_) => "BadPassphrase",
            AuthorizeFormError::Invalid(_) => "Invalid",
        }
    }

    #[test]
    fn bogus_and_expired_request_ids_do_not_increment_login_lockout() {
        let (store, now, _dir) = test_store();

        // Repeated fabricated request_ids across multiple IPs must fail as Expired
        // without touching the per-IP or global login failure trackers.
        for i in 0..(MAX_GLOBAL_LOGIN_FAILURES_PER_WINDOW + 5) {
            let ip = format!("203.0.113.{}", i % 4);
            let err = store
                .complete_authorize(&format!("bogus-request-{i}"), "wrong-passphrase", true, &ip)
                .unwrap_err();
            let variant = authorize_form_error_variant(&err);
            assert!(
                matches!(err, AuthorizeFormError::Expired),
                "expected Expired for bogus request_id on attempt {i}, got {variant}"
            );
        }

        // An expired (formerly valid) request_id must also fail as Expired without
        // incrementing login failures.
        let expiring = begin_test_auth(&store);
        *now.lock().unwrap() += TimeDelta::seconds(AUTH_REQUEST_TTL_SECS);
        for i in 0..(MAX_GLOBAL_LOGIN_FAILURES_PER_WINDOW + 5) {
            let ip = format!("198.51.100.{}", i % 4);
            let err = store
                .complete_authorize(&expiring.request_id, "wrong-passphrase", true, &ip)
                .unwrap_err();
            let variant = authorize_form_error_variant(&err);
            assert!(
                matches!(err, AuthorizeFormError::Expired),
                "expected Expired for expired request_id on attempt {i}, got {variant}"
            );
        }

        {
            let tracker = store.login_failures.lock().unwrap();
            assert!(
                tracker.global.is_empty(),
                "bogus/expired request_ids must not record global login failures"
            );
            assert!(
                tracker.per_ip.is_empty(),
                "bogus/expired request_ids must not record per-IP login failures"
            );
        }

        // A valid pending request still rejects a bad passphrase (and records it),
        // then succeeds with the real passphrase without being globally locked out.
        let valid = begin_test_auth(&store);
        let bad = store
            .complete_authorize(&valid.request_id, "wrong-passphrase", true, "203.0.113.0")
            .unwrap_err();
        match bad {
            AuthorizeFormError::BadPassphrase(pending) => {
                assert_eq!(pending.request_id, valid.request_id);
            }
            other => {
                let variant = authorize_form_error_variant(&other);
                panic!("expected BadPassphrase for valid request_id, got {variant}");
            }
        }
        assert_eq!(store.login_failures.lock().unwrap().global.len(), 1);

        let redirect = store
            .complete_authorize(&valid.request_id, TEST_PASSPHRASE, true, "203.0.113.0")
            .expect("valid request_id must not be locked out by prior bogus request_ids");
        assert!(redirect.contains("code="), "{redirect}");
        assert!(redirect.contains("state=test-state"), "{redirect}");
    }

    fn dcr_request(name: &str) -> RegisterClientRequest {
        RegisterClientRequest {
            redirect_uris: vec![TEST_REDIRECT_URI.to_owned()],
            client_name: Some(name.to_owned()),
            token_endpoint_auth_method: Some("none".to_owned()),
            grant_types: None,
            response_types: None,
        }
    }

    fn authorize_and_exchange_client(
        store: &OAuthStore,
        client_id: &str,
        client_secret: Option<&str>,
    ) -> super::TokenResponse {
        let verifier = "oauth_unit_test_pkce_verifier_0123456789_abcdefghijklmnop";
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let pending = store
            .begin_authorize(&AuthorizeQuery {
                response_type: "code".to_owned(),
                client_id: client_id.to_owned(),
                redirect_uri: TEST_REDIRECT_URI.to_owned(),
                code_challenge: challenge,
                code_challenge_method: "S256".to_owned(),
                state: None,
                scope: None,
            })
            .unwrap();
        let redirect = store
            .complete_authorize(&pending.request_id, TEST_PASSPHRASE, true, "127.0.0.1")
            .unwrap();
        let code = url::Url::parse(&redirect)
            .unwrap()
            .query_pairs()
            .find(|(k, _)| k == "code")
            .unwrap()
            .1
            .into_owned();
        store
            .exchange_token(
                &TokenRequest {
                    grant_type: "authorization_code".to_owned(),
                    code: Some(code),
                    redirect_uri: Some(TEST_REDIRECT_URI.to_owned()),
                    client_id: Some(client_id.to_owned()),
                    client_secret: client_secret.map(str::to_owned),
                    code_verifier: Some(verifier.to_owned()),
                    refresh_token: None,
                },
                None,
            )
            .unwrap()
    }

    fn oauth_client_exists(store: &OAuthStore, client_id: &str) -> bool {
        let db = store.db.lock().unwrap();
        db.query_row(
            "SELECT 1 FROM oauth_clients WHERE client_id = ?1",
            [client_id],
            |_| Ok(()),
        )
        .is_ok()
    }

    fn oauth_client_count(store: &OAuthStore) -> usize {
        let db = store.db.lock().unwrap();
        let count: i64 = db
            .query_row("SELECT COUNT(*) FROM oauth_clients", [], |r| r.get(0))
            .unwrap();
        usize::try_from(count).unwrap()
    }

    #[test]
    fn sliding_window_rate_limiter_bounds_tracked_ips_and_expires_window() {
        let mut limiter = SlidingWindowRateLimiter::new(60, 2, 100, 3);
        let t0 = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

        assert!(limiter.check_and_record("ip-1", t0));
        assert!(limiter.check_and_record("ip-2", t0 + TimeDelta::seconds(1)));
        assert!(limiter.check_and_record("ip-3", t0 + TimeDelta::seconds(2)));
        assert_eq!(limiter.per_ip.len(), 3);

        // Recording a 4th IP evicts the least-recently-active IP (ip-1).
        assert!(limiter.check_and_record("ip-4", t0 + TimeDelta::seconds(3)));
        assert_eq!(limiter.per_ip.len(), 3);
        assert!(!limiter.per_ip.contains_key("ip-1"));
        assert!(limiter.per_ip.contains_key("ip-4"));

        // Touching ip-2 refreshes its recency so ip-3 becomes oldest and gets evicted next.
        assert!(limiter.check_and_record("ip-2", t0 + TimeDelta::seconds(4)));
        assert!(!limiter.check_and_record("ip-2", t0 + TimeDelta::seconds(4)));
        assert!(limiter.check_and_record("ip-5", t0 + TimeDelta::seconds(5)));
        assert_eq!(limiter.per_ip.len(), 3);
        assert!(!limiter.per_ip.contains_key("ip-3"));
        assert!(limiter.per_ip.contains_key("ip-2"));

        // Advancing past the window expires all prior entries.
        assert!(limiter.check_and_record("ip-2", t0 + TimeDelta::seconds(65)));
        assert_eq!(limiter.per_ip.len(), 1);
        assert_eq!(limiter.global.len(), 1);
    }

    #[test]
    fn dcr_rate_limiting_enforces_per_ip_global_and_window_recovery() {
        let (store, now, _dir) = test_store();

        // Single IP can register up to MAX_DCR_PER_IP_PER_WINDOW times.
        for i in 0..MAX_DCR_PER_IP_PER_WINDOW {
            store
                .register_client(dcr_request(&format!("ip-a-{i}")), "203.0.113.1")
                .unwrap();
        }
        // Further attempts from the same IP are rejected with RateLimited without consuming global quota.
        for _ in 0..5 {
            let err = store
                .register_client(dcr_request("ip-a-extra"), "203.0.113.1")
                .unwrap_err();
            assert!(
                matches!(err, RegisterClientError::RateLimited(ref e) if e.error == "temporarily_unavailable"),
                "expected RateLimited, got {err:?}"
            );
        }

        // Other IPs can still consume the remaining global quota.
        let remaining_global = MAX_GLOBAL_DCR_PER_WINDOW - MAX_DCR_PER_IP_PER_WINDOW;
        for i in 0..remaining_global {
            let ip = format!("203.0.113.{}", 10 + (i / MAX_DCR_PER_IP_PER_WINDOW));
            store
                .register_client(dcr_request(&format!("other-{i}")), &ip)
                .unwrap();
        }

        // Once global quota is full, a brand-new IP is rejected and not inserted into per_ip.
        let err = store
            .register_client(dcr_request("global-blocked"), "198.51.100.99")
            .unwrap_err();
        assert!(
            matches!(err, RegisterClientError::RateLimited(ref e) if e.error == "temporarily_unavailable"),
            "expected global RateLimited, got {err:?}"
        );
        {
            let tracker = store.dcr_registrations.lock().unwrap();
            assert!(!tracker.per_ip.contains_key("198.51.100.99"));
            assert!(tracker.per_ip.len() <= MAX_TRACKED_DCR_IPS);
        }

        // Still rate-limited 1 second before the window expires.
        *now.lock().unwrap() += TimeDelta::seconds(DCR_RATE_LIMIT_WINDOW_SECS - 1);
        assert!(matches!(
            store.register_client(dcr_request("still-limited"), "198.51.100.99"),
            Err(RegisterClientError::RateLimited(_))
        ));

        // Advancing the final second expires the sliding window and allows registrations again.
        *now.lock().unwrap() += TimeDelta::seconds(1);
        store
            .register_client(dcr_request("recovered-ip-a"), "203.0.113.1")
            .unwrap();
        store
            .register_client(dcr_request("recovered-ip-d"), "198.51.100.99")
            .unwrap();
    }

    #[test]
    fn dcr_prunes_stale_unused_clients_and_preserves_active_token_and_static_clients() {
        let (store, now, _dir) = test_store();

        let unused = store
            .register_client(dcr_request("unused"), "203.0.113.1")
            .unwrap();
        let active_refresh = store
            .register_client(dcr_request("active-refresh"), "203.0.113.1")
            .unwrap();
        let active_access_only = store
            .register_client(dcr_request("active-access-only"), "203.0.113.1")
            .unwrap();
        let revoked_both = store
            .register_client(dcr_request("revoked-both"), "203.0.113.1")
            .unwrap();
        let inflight_auth = store
            .register_client(dcr_request("inflight-auth"), "203.0.113.1")
            .unwrap();

        // Issue active tokens for active_refresh (at t=0) and revoked_both (at t=0).
        let active_refresh_tok =
            authorize_and_exchange_client(&store, &active_refresh.client_id, None);
        let _revoked_tok = authorize_and_exchange_client(&store, &revoked_both.client_id, None);

        // Advance slightly (100s) and issue tokens for active_access_only so its access token
        // remains valid at t=STALE_DCR_CLIENT_TTL_SECS even after its refresh token is revoked.
        *now.lock().unwrap() += TimeDelta::seconds(100);
        let active_access_tok =
            authorize_and_exchange_client(&store, &active_access_only.client_id, None);
        {
            let ts = now.lock().unwrap().timestamp();
            let db = store.db.lock().unwrap();
            db.execute(
                "UPDATE oauth_refresh_tokens SET revoked_at = ?1 WHERE client_id = ?2",
                rusqlite::params![ts, &active_access_only.client_id],
            )
            .unwrap();
            db.execute(
                "UPDATE oauth_access_tokens SET revoked_at = ?1 WHERE client_id = ?2",
                rusqlite::params![ts, &revoked_both.client_id],
            )
            .unwrap();
            db.execute(
                "UPDATE oauth_refresh_tokens SET revoked_at = ?1 WHERE client_id = ?2",
                rusqlite::params![ts, &revoked_both.client_id],
            )
            .unwrap();
        }

        // Just before STALE_DCR_CLIENT_TTL_SECS, unused clients are not yet stale.
        *now.lock().unwrap() += TimeDelta::seconds(STALE_DCR_CLIENT_TTL_SECS - 101);
        let _ = store
            .register_client(dcr_request("pre-ttl"), "203.0.113.2")
            .unwrap();
        assert!(oauth_client_exists(&store, &unused.client_id));
        assert!(oauth_client_exists(&store, &revoked_both.client_id));

        // Start an in-flight authorize request on inflight_auth right before the stale TTL hits.
        let verifier = "inflight_verifier_0123456789_abcdefghijklmnopqrstuvwxyz_12";
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        store
            .begin_authorize(&AuthorizeQuery {
                response_type: "code".to_owned(),
                client_id: inflight_auth.client_id.clone(),
                redirect_uri: TEST_REDIRECT_URI.to_owned(),
                code_challenge: challenge,
                code_challenge_method: "S256".to_owned(),
                state: None,
                scope: None,
            })
            .unwrap();

        // Reaching STALE_DCR_CLIENT_TTL_SECS prunes unused & revoked-token clients while keeping
        // clients with an active refresh token, an active access token, or an in-flight auth request.
        *now.lock().unwrap() += TimeDelta::seconds(1);
        let _ = store
            .register_client(dcr_request("trigger-prune"), "203.0.113.2")
            .unwrap();
        assert!(!oauth_client_exists(&store, &unused.client_id));
        assert!(!oauth_client_exists(&store, &revoked_both.client_id));
        assert!(oauth_client_exists(&store, &active_refresh.client_id));
        assert!(oauth_client_exists(&store, &active_access_only.client_id));
        assert!(oauth_client_exists(&store, &inflight_auth.client_id));
        assert!(store.verify_access_token(&active_access_tok.access_token));

        // active_refresh can still rotate its refresh token (even after its 1h access token expired).
        let rotated = store
            .exchange_token(
                &TokenRequest {
                    grant_type: "refresh_token".to_owned(),
                    code: None,
                    redirect_uri: None,
                    client_id: Some(active_refresh.client_id.clone()),
                    client_secret: None,
                    code_verifier: None,
                    refresh_token: Some(active_refresh_tok.refresh_token),
                },
                None,
            )
            .unwrap();
        assert!(store.verify_access_token(&rotated.access_token));

        // Once active_access_only's access token and inflight_auth's auth request expire, they are pruned.
        *now.lock().unwrap() +=
            TimeDelta::seconds(AUTH_REQUEST_TTL_SECS.max(ACCESS_TOKEN_TTL_SECS) + 200);
        let _ = store
            .register_client(dcr_request("trigger-prune-2"), "203.0.113.3")
            .unwrap();
        assert!(!oauth_client_exists(&store, &active_access_only.client_id));
        assert!(!oauth_client_exists(&store, &inflight_auth.client_id));
        assert!(oauth_client_exists(&store, &active_refresh.client_id));

        // Once active_refresh's 90-day refresh token also expires, it becomes eligible for pruning.
        *now.lock().unwrap() += TimeDelta::seconds(REFRESH_TOKEN_TTL_SECS + 1);
        let _ = store
            .register_client(dcr_request("trigger-prune-3"), "203.0.113.4")
            .unwrap();
        assert!(!oauth_client_exists(&store, &active_refresh.client_id));

        // Configured static_client remains unaffected throughout.
        let static_tok =
            authorize_and_exchange_client(&store, "static-client", Some("static-secret"));
        assert!(store.verify_access_token(&static_tok.access_token));
    }

    #[test]
    fn dcr_enforces_hard_row_cap_without_evicting_active_clients_or_static_client() {
        let (store, now, _dir) = test_store();

        // Fill oauth_clients to MAX_OAUTH_CLIENTS across rate-limit windows while staying
        // younger than STALE_DCR_CLIENT_TTL_SECS so nothing ages out yet.
        let mut active_ids = Vec::new();
        for i in 0..MAX_OAUTH_CLIENTS {
            if i > 0 && i % MAX_GLOBAL_DCR_PER_WINDOW == 0 {
                *now.lock().unwrap() += TimeDelta::seconds(DCR_RATE_LIMIT_WINDOW_SECS);
            }
            let ip = format!("203.0.113.{}", (i / MAX_DCR_PER_IP_PER_WINDOW) % 250);
            let reg = store
                .register_client(dcr_request(&format!("cap-{i}")), &ip)
                .unwrap();
            if i < 3 {
                let _ = authorize_and_exchange_client(&store, &reg.client_id, None);
                active_ids.push(reg.client_id);
            }
        }
        assert_eq!(oauth_client_count(&store), MAX_OAUTH_CLIENTS);

        // Next registration must fail cleanly with CapacityExceeded instead of growing oauth_clients.
        let err = store
            .register_client(dcr_request("over-cap"), "198.51.100.1")
            .unwrap_err();
        assert!(
            matches!(err, RegisterClientError::CapacityExceeded(ref e) if e.error == "temporarily_unavailable"),
            "expected CapacityExceeded, got {err:?}"
        );
        assert_eq!(oauth_client_count(&store), MAX_OAUTH_CLIENTS);

        // Configured static_client continues working even when oauth_clients is at capacity.
        let static_tok =
            authorize_and_exchange_client(&store, "static-client", Some("static-secret"));
        assert!(store.verify_access_token(&static_tok.access_token));

        // Advancing past STALE_DCR_CLIENT_TTL_SECS prunes stale unused rows while preserving
        // all active-token clients, freeing room for new registrations.
        *now.lock().unwrap() += TimeDelta::seconds(STALE_DCR_CLIENT_TTL_SECS);
        let recovered = store
            .register_client(dcr_request("post-prune"), "198.51.100.2")
            .unwrap();
        assert!(oauth_client_exists(&store, &recovered.client_id));
        for active_id in &active_ids {
            assert!(
                oauth_client_exists(&store, active_id),
                "active-token client {active_id} must not be pruned or evicted"
            );
        }
        assert_eq!(oauth_client_count(&store), active_ids.len() + 1);
    }

    #[test]
    fn dcr_cap_never_evicts_active_token_clients_even_past_stale_ttl() {
        let (store, now, _dir) = test_store();

        // Populate MAX_OAUTH_CLIENTS active-token rows (created at t=0, refresh expires in 90d).
        let t0 = now.lock().unwrap().timestamp();
        {
            let db = store.db.lock().unwrap();
            for i in 0..MAX_OAUTH_CLIENTS {
                let cid = format!("dcr_active_{i}");
                let uris = serde_json::to_string(&[TEST_REDIRECT_URI]).unwrap();
                db.execute(
                    "INSERT INTO oauth_clients \
                     (client_id, client_secret_hash, auth_method, client_name, redirect_uris_json, created_at) \
                     VALUES (?1, NULL, 'none', ?2, ?3, ?4)",
                    rusqlite::params![&cid, &cid, &uris, t0],
                )
                .unwrap();
                db.execute(
                    "INSERT INTO oauth_refresh_tokens (token_hash, client_id, scope, expires_at) \
                     VALUES (?1, ?2, 'board:admin', ?3)",
                    rusqlite::params![format!("rt_hash_{i}"), &cid, t0 + REFRESH_TOKEN_TTL_SECS],
                )
                .unwrap();
            }
        }
        assert_eq!(oauth_client_count(&store), MAX_OAUTH_CLIENTS);

        // Even well past STALE_DCR_CLIENT_TTL_SECS, none of the active-token clients are evicted
        // and new DCR registrations are rejected cleanly with CapacityExceeded.
        *now.lock().unwrap() += TimeDelta::seconds(STALE_DCR_CLIENT_TTL_SECS * 2);
        let err = store
            .register_client(dcr_request("cannot-evict-active"), "198.51.100.10")
            .unwrap_err();
        assert!(
            matches!(err, RegisterClientError::CapacityExceeded(ref e) if e.error == "temporarily_unavailable"),
            "expected CapacityExceeded, got {err:?}"
        );
        assert_eq!(oauth_client_count(&store), MAX_OAUTH_CLIENTS);
    }
}
