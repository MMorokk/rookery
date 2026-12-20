//! Authentication, short-lived worker capabilities, and HTTP security guards.
//!
//! Security invariants:
//! - Operator bearer tokens live in a `0600` file inside a `0700` state dir and
//!   are registered with the shared redactor.
//! - One-time web bootstrap codes expire within [`BOOTSTRAP_CODE_TTL_SECS`]
//!   (60s), are single-use, and can only be minted with the operator bearer
//!   token (never a session cookie).
//! - Worker credentials are scoped to `(run, worker, task, plan, role, route)`
//!   and are strictly separated from operator tokens.
//! - Every HTTP request must carry a loopback `Host` header; state-changing
//!   requests with an `Origin` header must match the loopback origin.
//! - Secrets are never accepted from URL query strings.

use std::{
    collections::HashMap,
    net::IpAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::Request,
    http::{header, HeaderMap, Method},
    middleware::Next,
    response::{IntoResponse, Response},
};
use rookery_core::{
    api::operator::{BootstrapCodeResponse, BOOTSTRAP_CODE_TTL_SECS},
    domain::worker::RoleKind,
    ids::{PlanId, ProfileName, RoleName, RouteId, RunId, TaskId, WorkerId},
    redact::{register_secret, unregister_secret},
    timestamp::Timestamp,
    traits::Clock,
};
use tokio::sync::Mutex;
use url::Url;

use crate::error::ServerError;

/// Name of the HttpOnly browser session cookie set by `POST /v1/auth/bootstrap`.
pub const SESSION_COOKIE_NAME: &str = "rookery_session";
/// Lifetime of a web UI session cookie (12 hours).
const SESSION_TTL: Duration = Duration::from_secs(12 * 3600);
/// Default lifetime of a short-lived worker credential (2 hours).
const WORKER_CRED_TTL: Duration = Duration::from_secs(2 * 3600);

/// RAII guard that registers a secret with the process-wide redactor and
/// unregisters it when dropped.
pub struct SecretGuard(String);

impl SecretGuard {
    pub fn new(secret: String) -> Self {
        register_secret(&secret);
        Self(secret)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl Drop for SecretGuard {
    fn drop(&mut self) {
        unregister_secret(&self.0);
    }
}

impl std::fmt::Debug for SecretGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretGuard([REDACTED])")
    }
}

/// Constant-time equality comparison for bearer tokens and session IDs.
pub fn ct_eq(a: &str, b: &str) -> bool {
    let a_bytes = a.as_bytes();
    let b_bytes = b.as_bytes();
    if a_bytes.len() != b_bytes.len() {
        return false;
    }
    a_bytes
        .iter()
        .zip(b_bytes.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

fn random_token(prefix: &str) -> String {
    format!(
        "{prefix}_{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

struct BootstrapEntry {
    _guard: SecretGuard,
    expires_at: Timestamp,
}

struct SessionEntry {
    _guard: SecretGuard,
    expires_at: Timestamp,
}

/// Authenticated scope derived exclusively from a worker's short-lived
/// capability token. No request field can widen or override this scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerScope {
    pub run_id: RunId,
    pub worker_id: WorkerId,
    pub task_id: Option<TaskId>,
    pub plan_id: Option<PlanId>,
    pub role: RoleName,
    pub role_kind: RoleKind,
    pub profile: ProfileName,
    pub route: Option<RouteId>,
}

struct WorkerCredEntry {
    _guard: SecretGuard,
    scope: WorkerScope,
    credential_file: Option<PathBuf>,
    expires_at: Timestamp,
}

/// Manages operator tokens, one-time web bootstrap codes, browser session
/// cookies, and short-lived per-worker credentials.
pub struct AuthManager {
    operator_token: SecretGuard,
    token_path: PathBuf,
    clock: Arc<dyn Clock>,
    bootstrap_codes: Mutex<HashMap<String, BootstrapEntry>>,
    sessions: Mutex<HashMap<String, SessionEntry>>,
    worker_creds: Mutex<HashMap<String, WorkerCredEntry>>,
}

impl AuthManager {
    /// Initialize operator authentication in `state_dir`: creates `0700` dir
    /// and writes a fresh random bearer token into `0600` `operator.token`.
    pub async fn new(state_dir: &Path, clock: Arc<dyn Clock>) -> std::io::Result<Self> {
        tokio::fs::create_dir_all(state_dir).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(state_dir, std::fs::Permissions::from_mode(0o700)).await?;
        }
        let token = random_token("rk");
        let token_path = state_dir.join("operator.token");
        write_private_file(&token_path, token.as_bytes()).await?;
        Ok(Self {
            operator_token: SecretGuard::new(token),
            token_path,
            clock,
            bootstrap_codes: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            worker_creds: Mutex::new(HashMap::new()),
        })
    }

    /// Path to the `0600` operator bearer token file.
    pub fn token_path(&self) -> &Path {
        &self.token_path
    }

    /// Expose the operator bearer token (for tests and local wiring only; never log).
    pub fn operator_token(&self) -> &str {
        self.operator_token.expose()
    }

    /// Verify that the request carries the operator bearer token in the
    /// `Authorization` header (session cookies are NOT accepted here).
    pub fn verify_operator_bearer(&self, headers: &HeaderMap) -> Result<(), ServerError> {
        let Some(candidate) = extract_bearer(headers) else {
            return Err(ServerError::unauthorized(
                "operator bearer token required in Authorization header",
            ));
        };
        if ct_eq(candidate, self.operator_token.expose()) {
            Ok(())
        } else {
            Err(ServerError::unauthorized("invalid operator bearer token"))
        }
    }

    /// Verify operator authentication via either `Authorization: Bearer` or a
    /// valid `rookery_session` cookie. Rejects secrets in URL query parameters.
    pub async fn verify_operator_request(
        &self,
        headers: &HeaderMap,
        query: Option<&str>,
    ) -> Result<(), ServerError> {
        reject_url_secrets(query)?;
        if let Some(candidate) = extract_bearer(headers) {
            if ct_eq(candidate, self.operator_token.expose()) {
                return Ok(());
            }
            return Err(ServerError::unauthorized("invalid operator bearer token"));
        }
        if let Some(cookie_val) = extract_cookie(headers, SESSION_COOKIE_NAME) {
            let now = self.clock.now();
            let mut sessions = self.sessions.lock().await;
            sessions.retain(|_, entry| entry.expires_at > now);
            let matched = sessions
                .iter()
                .any(|(k, entry)| entry.expires_at > now && ct_eq(cookie_val, k));
            if matched {
                return Ok(());
            }
            return Err(ServerError::unauthorized(
                "invalid or expired session cookie",
            ));
        }
        Err(ServerError::unauthorized(
            "missing operator authentication credential",
        ))
    }

    /// Mint a single-use web UI bootstrap code valid for [`BOOTSTRAP_CODE_TTL_SECS`].
    pub async fn mint_bootstrap_code(&self) -> BootstrapCodeResponse {
        let now = self.clock.now();
        let expires_at = now.add(Duration::from_secs(BOOTSTRAP_CODE_TTL_SECS));
        let code = random_token("rkb");
        let mut codes = self.bootstrap_codes.lock().await;
        codes.retain(|_, entry| entry.expires_at > now);
        codes.insert(
            code.clone(),
            BootstrapEntry {
                _guard: SecretGuard::new(code.clone()),
                expires_at,
            },
        );
        BootstrapCodeResponse { code, expires_at }
    }

    /// Exchange a single-use bootstrap code for a new session cookie value.
    pub async fn exchange_bootstrap_code(&self, candidate: &str) -> Result<String, ServerError> {
        let candidate = candidate.trim();
        if candidate.is_empty() {
            return Err(ServerError::unauthorized("bootstrap code is empty"));
        }
        let now = self.clock.now();
        let mut codes = self.bootstrap_codes.lock().await;
        codes.retain(|_, entry| entry.expires_at > now);
        let matched_key = codes
            .iter()
            .find(|(k, entry)| entry.expires_at > now && ct_eq(candidate, k))
            .map(|(k, _)| k.clone());
        let Some(key) = matched_key else {
            return Err(ServerError::unauthorized(
                "invalid, expired, or already used bootstrap code",
            ));
        };
        // Single-use: remove immediately so replay fails.
        codes.remove(&key);
        drop(codes);

        let session_id = random_token("rks");
        let expires_at = now.add(SESSION_TTL);
        let mut sessions = self.sessions.lock().await;
        sessions.retain(|_, entry| entry.expires_at > now);
        sessions.insert(
            session_id.clone(),
            SessionEntry {
                _guard: SecretGuard::new(session_id.clone()),
                expires_at,
            },
        );
        Ok(session_id)
    }

    /// Build the `Set-Cookie` header value for a validated browser session.
    pub fn session_cookie_header(session_id: &str) -> String {
        format!("{SESSION_COOKIE_NAME}={session_id}; HttpOnly; SameSite=Strict; Path=/")
    }

    /// Issue a short-lived capability token scoped to one worker. Optionally
    /// writes it to `credential_file` with mode `0600`.
    pub async fn issue_worker_credential(
        &self,
        scope: WorkerScope,
        credential_file: Option<PathBuf>,
        ttl: Option<Duration>,
    ) -> std::io::Result<String> {
        let token = random_token("rkw");
        if let Some(ref path) = credential_file {
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            write_private_file(path, token.as_bytes()).await?;
        }
        let now = self.clock.now();
        let expires_at = now.add(ttl.unwrap_or(WORKER_CRED_TTL));
        let mut creds = self.worker_creds.lock().await;
        creds.retain(|_, entry| entry.expires_at > now);
        creds.insert(
            token.clone(),
            WorkerCredEntry {
                _guard: SecretGuard::new(token.clone()),
                scope,
                credential_file,
                expires_at,
            },
        );
        Ok(token)
    }

    /// Validate a worker API request credential and return its immutable scope.
    /// Explicitly rejects operator tokens and session cookies.
    pub async fn verify_worker_request(
        &self,
        headers: &HeaderMap,
        query: Option<&str>,
    ) -> Result<WorkerScope, ServerError> {
        reject_url_secrets(query)?;
        let Some(candidate) = extract_bearer(headers) else {
            return Err(ServerError::unauthorized(
                "worker credential required in Authorization header",
            ));
        };
        if ct_eq(candidate, self.operator_token.expose()) {
            return Err(ServerError::unauthorized(
                "operator credentials are not accepted on the worker API",
            ));
        }
        let now = self.clock.now();
        let mut creds = self.worker_creds.lock().await;
        creds.retain(|_, entry| entry.expires_at > now);
        for (k, entry) in creds.iter() {
            if entry.expires_at > now && ct_eq(candidate, k) {
                return Ok(entry.scope.clone());
            }
        }
        Err(ServerError::unauthorized(
            "invalid, expired, or revoked worker credential",
        ))
    }

    /// Update the task or plan bound to an active worker credential (e.g., when
    /// a persistent worker receives a new task assignment from the scheduler).
    pub async fn update_worker_scope(
        &self,
        worker_id: WorkerId,
        task_id: Option<TaskId>,
        plan_id: Option<PlanId>,
    ) {
        let mut creds = self.worker_creds.lock().await;
        for entry in creds.values_mut() {
            if entry.scope.worker_id == worker_id {
                if task_id.is_some() {
                    entry.scope.task_id = task_id;
                }
                if plan_id.is_some() {
                    entry.scope.plan_id = plan_id;
                }
            }
        }
    }

    /// Revoke all credentials issued to `worker_id` and delete their files.
    pub async fn revoke_worker(&self, worker_id: WorkerId) {
        let files: Vec<PathBuf> = {
            let mut creds = self.worker_creds.lock().await;
            let mut removed_files = Vec::new();
            creds.retain(|_, entry| {
                if entry.scope.worker_id == worker_id {
                    if let Some(p) = &entry.credential_file {
                        removed_files.push(p.clone());
                    }
                    false
                } else {
                    true
                }
            });
            removed_files
        };
        for path in files {
            let _ = tokio::fs::remove_file(path).await;
        }
    }

    /// Revoke all credentials belonging to a run and delete their files.
    pub async fn revoke_run(&self, run_id: RunId) {
        let files: Vec<PathBuf> = {
            let mut creds = self.worker_creds.lock().await;
            let mut removed_files = Vec::new();
            creds.retain(|_, entry| {
                if entry.scope.run_id == run_id {
                    if let Some(p) = &entry.credential_file {
                        removed_files.push(p.clone());
                    }
                    false
                } else {
                    true
                }
            });
            removed_files
        };
        for path in files {
            let _ = tokio::fs::remove_file(path).await;
        }
    }
}

async fn write_private_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    // Never truncate an existing path. It may be a symlink, or an old
    // credential file with overly permissive access bits.
    let temp = path.with_extension(uuid::Uuid::new_v4().to_string());
    let mut opts = tokio::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut file = opts.open(&temp).await?;
    let result = async {
        file.write_all(bytes).await?;
        file.flush().await?;
        drop(file);
        tokio::fs::rename(&temp, path).await
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
    }
    result
}

fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    let val = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    val.strip_prefix("Bearer ").map(str::trim)
}

fn extract_cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    for value in headers.get_all(header::COOKIE) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for pair in raw.split(';') {
            let pair = pair.trim();
            if let Some((k, v)) = pair.split_once('=') {
                if k.trim() == name {
                    return Some(v.trim());
                }
            }
        }
    }
    None
}

fn reject_url_secrets(query: Option<&str>) -> Result<(), ServerError> {
    let Some(q) = query else {
        return Ok(());
    };
    for pair in q.split('&') {
        let key = pair.split('=').next().unwrap_or("").to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "token" | "access_token" | "bearer" | "code" | "api_key" | "secret"
        ) {
            return Err(ServerError::bad_request(
                "credentials and bootstrap codes must never be passed in URL query strings",
            ));
        }
    }
    Ok(())
}

/// Validate that a `Host` header refers strictly to loopback (`127.0.0.1`,
/// `[::1]`, or `localhost`). Prevents DNS rebinding attacks.
pub fn validate_loopback_host(headers: &HeaderMap) -> Result<(String, Option<u16>), ServerError> {
    let Some(raw_host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return Err(ServerError::forbidden("missing Host header"));
    };
    parse_loopback_authority(raw_host)
        .ok_or_else(|| ServerError::forbidden("Host header must be a loopback address"))
}

fn parse_loopback_authority(authority: &str) -> Option<(String, Option<u16>)> {
    let parsed = Url::parse(&format!("http://{authority}")).ok()?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return None;
    }
    let host_str = parsed.host_str()?.to_ascii_lowercase();
    let is_loopback = if host_str == "localhost" {
        true
    } else {
        let bare = host_str
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(&host_str);
        bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
    };
    if !is_loopback {
        return None;
    }
    Some((host_str, parsed.port()))
}

/// Validate `Origin` header on state-changing requests (`POST`, `PUT`,
/// `DELETE`, `PATCH`). Non-browser clients without `Origin` are permitted;
/// browser requests must match the loopback `Host`. CORS is disabled.
pub fn validate_same_origin(
    method: &Method,
    headers: &HeaderMap,
    host: &(String, Option<u16>),
) -> Result<(), ServerError> {
    let state_changing = matches!(
        *method,
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    );
    if !state_changing {
        return Ok(());
    }
    let Some(origin_hdr) = headers.get(header::ORIGIN) else {
        return Ok(());
    };
    let Ok(origin_str) = origin_hdr.to_str() else {
        return Err(ServerError::forbidden("invalid Origin header"));
    };
    let Ok(url) = Url::parse(origin_str) else {
        return Err(ServerError::forbidden("malformed Origin header"));
    };
    if !matches!(url.scheme(), "http" | "https") {
        return Err(ServerError::forbidden(
            "Origin scheme must be http or https",
        ));
    }
    let Some(origin_host) = url.host_str().map(str::to_ascii_lowercase) else {
        return Err(ServerError::forbidden("Origin missing host"));
    };
    let origin_port = url.port();
    if origin_host != host.0 || origin_port != host.1 {
        return Err(ServerError::forbidden(
            "cross-origin state-changing request denied",
        ));
    }
    Ok(())
}

/// Axum middleware enforcing loopback `Host`, same-origin `Origin` on
/// state-changing requests, and rejecting credentials in URL query strings.
pub async fn security_middleware(req: Request, next: Next) -> Response {
    if let Err(err) = reject_url_secrets(req.uri().query()) {
        return err.into_response();
    }
    let host = match validate_loopback_host(req.headers()) {
        Ok(h) => h,
        Err(err) => return err.into_response(),
    };
    if let Err(err) = validate_same_origin(req.method(), req.headers(), &host) {
        return err.into_response();
    }
    next.run(req).await
}
