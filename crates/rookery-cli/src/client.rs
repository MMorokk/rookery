//! Authenticated loopback HTTP and SSE client for the rookery operator API (`/v1`).
//!
//! Security invariants (spec 6.4, `docs/contracts/operator-api.md`, ADR 0007):
//! - Loopback addresses only (`127.0.0.1`, `::1`, `localhost`).
//! - Ambient HTTP proxies are disabled (`no_proxy`) and redirects are disabled
//!   (`Policy::none`) so bearer credentials never leave loopback.
//! - Operator bearer tokens are read strictly from a `0600` runtime file (never
//!   argv or URLs), registered with `rookery_core::redact::register_secret`,
//!   and sent exclusively via the `Authorization: Bearer` header.
//! - Request bodies are bounded by `rookery_core::api::MAX_REQUEST_BYTES`.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use rookery_core::api::operator::{
    paths, AddModelRequest, AddProfileRequest, AnswerQuestionRequest, AnswerQuestionResponse,
    ApprovalList, ApprovalView, ApprovePlanRequest, ApproveScopeRequest, BootstrapCodeResponse,
    CleanupResponse, CreatePlanRequest, CreateRunRequest, CreateRunResponse, CreateScopeRequest,
    DaemonStatus, DaemonStopRequest, DecisionList, DiscoverRequest, DiscoverResponse, DoctorReport,
    EventStreamQuery, LocalModelView, LogsQuery, LogsResponse, MessageAccepted, ModelDoctorRequest,
    ModelList, OperatorMessageRequest, PlanView, ProfileList, ReauthenticateResponse,
    RenameProfileRequest, ResolveApprovalRequest, RouteList, RoutingExplanation,
    RunControlResponse, RunList, RunListQuery, RunStatus, RunUsage, ScopeView,
    SimulateRoutingRequest, SimulateRoutingResponse, StopRunRequest, VerifyProfileResponse,
    VerifyRouteResponse,
};
use rookery_core::api::{Ack, ApiError, MAX_REQUEST_BYTES};
use rookery_core::domain::catalog::RouteEntry;
use rookery_core::domain::event::Event;
use rookery_core::domain::profile::Profile;
use rookery_core::error::ErrorCode;
use rookery_core::ids::{
    ApprovalId, PlanId, ProfileName, QuestionId, RevisionNumber, RouteId, RunId, ScopeId, TaskId,
    WorkerId,
};
use rookery_core::redact::{redact, register_secret, REDACTED};
use serde::de::DeserializeOwned;
use serde::Serialize;
use url::Url;

use crate::error::{CliError, CliResult};
use crate::paths::RookeryPaths;

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_SSE_LINE_BYTES: usize = 512 * 1024;

/// Hook for starting the local daemon on demand.
pub trait DaemonStarter: Send + Sync {
    /// Attempt to start the daemon for `paths`, returning its loopback endpoint
    /// and token once ready.
    fn start(&self, paths: &RookeryPaths) -> CliResult<DaemonConnection>;
}

/// Resolved loopback endpoint and bearer credential.
#[derive(Clone)]
pub struct DaemonConnection {
    /// Validated loopback base URL (`http://127.0.0.1:<port>` or `http://[::1]:<port>`).
    pub base_url: Url,
    /// Socket address corresponding to `base_url`.
    pub addr: SocketAddr,
    /// Operator bearer token (registered with the process redactor).
    token: String,
}

impl fmt::Debug for DaemonConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DaemonConnection")
            .field("base_url", &self.base_url.as_str())
            .field("addr", &self.addr)
            .field("token", &REDACTED)
            .finish()
    }
}

impl DaemonConnection {
    /// Construct a validated loopback connection, registering `token` with the
    /// redactor immediately.
    pub fn new(addr: SocketAddr, token: String) -> CliResult<Self> {
        if !addr.ip().is_loopback() {
            return Err(CliError::Config(format!(
                "refusing non-loopback daemon address `{addr}`; operator API is loopback-only"
            )));
        }
        let token = token.trim().to_owned();
        if token.is_empty() {
            return Err(CliError::Unauthorized(
                "operator bearer token is empty".to_owned(),
            ));
        }
        if token.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(CliError::Unauthorized(
                "operator bearer token contains invalid whitespace or control characters"
                    .to_owned(),
            ));
        }
        register_secret(&token);
        let base_url = loopback_base_url(addr)?;
        Ok(Self {
            base_url,
            addr,
            token,
        })
    }

    /// Parse a loopback endpoint string (`127.0.0.1:41234`, `[::1]:41234`,
    /// `http://127.0.0.1:41234`, or `localhost:41234`), rejecting any
    /// non-loopback host, credentials in URL, query string, or path.
    pub fn parse_loopback_addr(raw: &str) -> CliResult<SocketAddr> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CliError::Config("daemon endpoint must not be empty".into()));
        }
        if trimmed.contains('@') || trimmed.contains('?') || trimmed.contains('#') {
            return Err(CliError::Config(
                "daemon endpoint must not contain credentials, query strings, or fragments".into(),
            ));
        }
        if let Ok(addr) = trimmed.parse::<SocketAddr>() {
            if !addr.ip().is_loopback() {
                return Err(CliError::Config(format!(
                    "refusing non-loopback daemon address `{addr}`; operator API is loopback-only"
                )));
            }
            if addr.port() == 0 {
                return Err(CliError::Config(
                    "daemon endpoint port must be non-zero for client connections".into(),
                ));
            }
            return Ok(addr);
        }

        let candidate = if trimmed.contains("://") {
            trimmed.to_owned()
        } else {
            format!("http://{trimmed}")
        };
        let url = Url::parse(&candidate)
            .map_err(|e| CliError::Config(format!("invalid daemon endpoint: {e}")))?;
        if url.scheme() != "http" {
            return Err(CliError::Config(format!(
                "unsupported daemon endpoint scheme `{}`; expected `http` on loopback",
                url.scheme()
            )));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(CliError::Config(
                "daemon endpoint URL must never contain credentials".into(),
            ));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(CliError::Config(
                "daemon endpoint URL must not contain query strings or fragments".into(),
            ));
        }
        if !matches!(url.path(), "" | "/") {
            return Err(CliError::Config(format!(
                "daemon endpoint URL must not include a path (found `{}`)",
                url.path()
            )));
        }
        let port = url.port().filter(|&p| p != 0).ok_or_else(|| {
            CliError::Config("daemon endpoint must specify a non-zero port".into())
        })?;
        let host = url
            .host_str()
            .ok_or_else(|| CliError::Config("daemon endpoint missing host".into()))?;
        let ip: IpAddr = if host.eq_ignore_ascii_case("localhost") {
            IpAddr::from([127, 0, 0, 1])
        } else {
            let unbracketed = host.trim_start_matches('[').trim_end_matches(']');
            unbracketed.parse::<IpAddr>().map_err(|_| {
                CliError::Config(format!(
                    "refusing non-loopback daemon host `{host}`; operator API is loopback-only"
                ))
            })?
        };
        if !ip.is_loopback() {
            return Err(CliError::Config(format!(
                "refusing non-loopback daemon address `{ip}`; operator API is loopback-only"
            )));
        }
        Ok(SocketAddr::new(ip, port))
    }

    /// Discover a running daemon's loopback address and `0600` bearer token from
    /// `paths` (and optional `--endpoint` override).
    pub fn discover(paths: &RookeryPaths, endpoint_override: Option<&str>) -> CliResult<Self> {
        let addr_raw = if let Some(ep) = endpoint_override {
            ep.to_owned()
        } else {
            let addr_path = paths.daemon_addr_file();
            std::fs::read_to_string(&addr_path).map_err(|e| {
                CliError::DaemonUnavailable(format!(
                    "cannot read daemon address file `{}`: {e}",
                    addr_path.display()
                ))
            })?
        };
        let addr = Self::parse_loopback_addr(&addr_raw)?;
        let token_path = paths.operator_token_file();
        let token = read_restricted_token_file(&token_path)?;
        Self::new(addr, token)
    }
}

/// Read an operator token file, enforcing `0600` (no group/other bits) on Unix.
pub fn read_restricted_token_file(path: &Path) -> CliResult<String> {
    let meta = std::fs::metadata(path).map_err(|e| {
        CliError::DaemonUnavailable(format!(
            "cannot access operator token file `{}`: {e}",
            path.display()
        ))
    })?;
    if !meta.is_file() {
        return Err(CliError::Unauthorized(format!(
            "operator token path `{}` is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(CliError::Unauthorized(format!(
                "operator token file `{}` has insecure permissions {:04o}; expected 0600",
                path.display(),
                mode
            )));
        }
    }
    let raw = std::fs::read_to_string(path).map_err(|e| {
        CliError::Unauthorized(format!(
            "cannot read operator token file `{}`: {e}",
            path.display()
        ))
    })?;
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() {
        return Err(CliError::Unauthorized(format!(
            "operator token file `{}` is empty",
            path.display()
        )));
    }
    register_secret(&trimmed);
    Ok(trimmed)
}

fn loopback_base_url(addr: SocketAddr) -> CliResult<Url> {
    let host = match addr.ip() {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => format!("[{v6}]"),
    };
    Url::parse(&format!("http://{host}:{}", addr.port()))
        .map_err(|e| CliError::Config(format!("failed to construct loopback URL: {e}")))
}

/// Authenticated HTTP + SSE client for the local rookery daemon.
#[derive(Clone)]
pub struct OperatorClient {
    conn: DaemonConnection,
    http: reqwest::Client,
    sse_http: reqwest::Client,
}

impl fmt::Debug for OperatorClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OperatorClient")
            .field("conn", &self.conn)
            .finish()
    }
}

impl OperatorClient {
    pub(crate) async fn terminal_dashboard(&self, run: RunId) -> CliResult<()> {
        rookery_tui::run(self.base_url().as_str(), &self.conn.token, run)
            .await
            .map_err(CliError::Failure)
    }

    /// Create a client bound to an already-validated loopback `DaemonConnection`.
    pub fn new(conn: DaemonConnection) -> CliResult<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .timeout(DEFAULT_REQUEST_TIMEOUT)
            .build()
            .map_err(|e| CliError::Failure(format!("failed to initialize HTTP client: {e}")))?;

        let sse_http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .build()
            .map_err(|e| CliError::Failure(format!("failed to initialize SSE HTTP client: {e}")))?;

        Ok(Self {
            conn,
            http,
            sse_http,
        })
    }

    /// Connect to a running daemon discovered from `paths` / `endpoint_override`,
    /// or invoke `starter` if auto-start is enabled and no daemon is reachable.
    pub async fn connect_or_start(
        paths: &RookeryPaths,
        endpoint_override: Option<&str>,
        starter: Option<&dyn DaemonStarter>,
    ) -> CliResult<Self> {
        match DaemonConnection::discover(paths, endpoint_override) {
            Ok(conn) => {
                let client = Self::new(conn)?;
                if endpoint_override.is_some() || starter.is_none() {
                    return Ok(client);
                }
                match client.daemon_status().await {
                    Ok(_) => Ok(client),
                    Err(CliError::DaemonUnavailable(_)) => {
                        let starter = starter.expect("checked above");
                        let started = starter.start(paths)?;
                        Self::new(started)
                    }
                    Err(other) => Err(other),
                }
            }
            Err(CliError::DaemonUnavailable(msg)) => {
                if let Some(starter) = starter {
                    let started = starter.start(paths)?;
                    Self::new(started)
                } else {
                    Err(CliError::DaemonUnavailable(msg))
                }
            }
            Err(other) => Err(other),
        }
    }

    /// Loopback base URL of the connected daemon.
    pub fn base_url(&self) -> &Url {
        &self.conn.base_url
    }

    /// Loopback socket address of the connected daemon.
    pub fn addr(&self) -> SocketAddr {
        self.conn.addr
    }

    fn auth_headers(&self) -> CliResult<HeaderMap> {
        let mut headers = HeaderMap::new();
        let val = HeaderValue::from_str(&format!("Bearer {}", self.conn.token)).map_err(|_| {
            CliError::Unauthorized("operator bearer token cannot be encoded as header".into())
        })?;
        headers.insert(AUTHORIZATION, val);
        Ok(headers)
    }

    fn build_url(&self, path: &str, query: &[(&str, String)]) -> CliResult<Url> {
        let mut url = self
            .conn
            .base_url
            .join(path)
            .map_err(|e| CliError::Failure(format!("invalid API path `{path}`: {e}")))?;
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in query {
                pairs.append_pair(k, v);
            }
        }
        Ok(url)
    }

    async fn request_json<Req, Resp>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Req>,
    ) -> CliResult<Resp>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        let url = self.build_url(path, query)?;
        let mut req = self.http.request(method, url).headers(self.auth_headers()?);
        if let Some(payload) = body {
            let bytes = serde_json::to_vec(payload)
                .map_err(|e| CliError::Failure(format!("failed to serialize request: {e}")))?;
            if bytes.len() > MAX_REQUEST_BYTES {
                return Err(CliError::Usage(format!(
                    "request payload ({} bytes) exceeds maximum allowed size ({} bytes)",
                    bytes.len(),
                    MAX_REQUEST_BYTES
                )));
            }
            req = req.header(CONTENT_TYPE, "application/json").body(bytes);
        }

        let resp = req.send().await.map_err(map_transport_error)?;
        let status = resp.status();
        let bytes = resp.bytes().await.map_err(map_transport_error)?;

        if !status.is_success() {
            return Err(decode_api_error(status, &bytes));
        }

        serde_json::from_slice::<Resp>(&bytes).map_err(|e| {
            let raw = String::from_utf8_lossy(&bytes);
            let snippet = redact(&raw);
            CliError::Failure(format!(
                "failed to decode daemon response from `{path}`: {e} (body: {snippet})"
            ))
        })
    }

    // ---- daemon / auth / doctor --------------------------------------------

    /// `GET /v1/daemon/status`.
    pub async fn daemon_status(&self) -> CliResult<DaemonStatus> {
        self.request_json::<(), _>(Method::GET, paths::DAEMON_STATUS, &[], None)
            .await
    }

    /// `POST /v1/daemon/stop`.
    pub async fn daemon_stop(
        &self,
        req: &DaemonStopRequest,
    ) -> CliResult<rookery_core::api::operator::StopReport> {
        self.request_json(Method::POST, paths::DAEMON_STOP, &[], Some(req))
            .await
    }

    /// `GET /v1/doctor`.
    pub async fn doctor(&self) -> CliResult<DoctorReport> {
        self.request_json::<(), _>(Method::GET, paths::DOCTOR, &[], None)
            .await
    }

    /// `POST /v1/auth/bootstrap-code`.
    pub async fn auth_bootstrap_code(&self) -> CliResult<BootstrapCodeResponse> {
        let resp: BootstrapCodeResponse = self
            .request_json::<(), _>(Method::POST, paths::AUTH_BOOTSTRAP_CODE, &[], None)
            .await?;
        register_secret(&resp.code);
        Ok(resp)
    }

    // ---- profiles ----------------------------------------------------------

    /// `POST /v1/profiles`.
    pub async fn profiles_add(&self, req: &AddProfileRequest) -> CliResult<Profile> {
        self.request_json(Method::POST, paths::PROFILES, &[], Some(req))
            .await
    }

    /// `GET /v1/profiles`.
    pub async fn profiles_list(&self) -> CliResult<ProfileList> {
        self.request_json::<(), _>(Method::GET, paths::PROFILES, &[], None)
            .await
    }

    /// `POST /v1/profiles/{name}/verify`.
    pub async fn profiles_verify(&self, name: &ProfileName) -> CliResult<VerifyProfileResponse> {
        self.profiles_verify_with_attestation(name, false).await
    }

    pub async fn profiles_verify_with_attestation(
        &self,
        name: &ProfileName,
        attended: bool,
    ) -> CliResult<VerifyProfileResponse> {
        let path = format!("/v1/profiles/{name}/verify");
        let path = if attended {
            format!("{path}?attest_calibration=true")
        } else {
            path
        };
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/profiles/{name}/reauthenticate`.
    pub async fn profiles_reauthenticate(
        &self,
        name: &ProfileName,
    ) -> CliResult<ReauthenticateResponse> {
        let path = format!("/v1/profiles/{name}/reauthenticate");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/profiles/{name}/rename`.
    pub async fn profiles_rename(
        &self,
        old_name: &ProfileName,
        req: &RenameProfileRequest,
    ) -> CliResult<Profile> {
        let path = format!("/v1/profiles/{old_name}/rename");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `DELETE /v1/profiles/{name}`.
    pub async fn profiles_remove(&self, name: &ProfileName) -> CliResult<Ack> {
        let path = format!("/v1/profiles/{name}");
        self.request_json::<(), _>(Method::DELETE, &path, &[], None)
            .await
    }

    // ---- models ------------------------------------------------------------

    /// `GET /v1/models`.
    pub async fn models_list(&self) -> CliResult<ModelList> {
        self.request_json::<(), _>(Method::GET, paths::MODELS, &[], None)
            .await
    }

    /// `POST /v1/models`.
    pub async fn models_add(&self, req: &AddModelRequest) -> CliResult<LocalModelView> {
        self.request_json(Method::POST, paths::MODELS, &[], Some(req))
            .await
    }

    /// `POST /v1/models/doctor`.
    pub async fn models_doctor(&self, req: &ModelDoctorRequest) -> CliResult<DoctorReport> {
        self.request_json(Method::POST, paths::MODELS_DOCTOR, &[], Some(req))
            .await
    }

    // ---- catalog -----------------------------------------------------------

    /// `GET /v1/catalog/routes`.
    pub async fn catalog_list(&self, purpose: Option<&str>) -> CliResult<RouteList> {
        let mut query = Vec::new();
        if let Some(p) = purpose {
            query.push(("purpose", p.to_owned()));
        }
        self.request_json::<(), _>(Method::GET, paths::CATALOG_ROUTES, &query, None)
            .await
    }

    /// `GET /v1/catalog/routes/{route_id}`.
    pub async fn catalog_show(&self, route_id: &RouteId) -> CliResult<RouteEntry> {
        let path = format!("/v1/catalog/routes/{route_id}");
        self.request_json::<(), _>(Method::GET, &path, &[], None)
            .await
    }

    /// `POST /v1/catalog/routes/{route_id}/verify`.
    pub async fn catalog_verify(&self, route_id: &RouteId) -> CliResult<VerifyRouteResponse> {
        self.catalog_verify_with_attestation(route_id, false).await
    }

    pub async fn catalog_verify_with_attestation(
        &self,
        route_id: &RouteId,
        attended: bool,
    ) -> CliResult<VerifyRouteResponse> {
        let path = format!("/v1/catalog/routes/{route_id}/verify");
        let path = if attended {
            format!("{path}?attest_calibration=true")
        } else {
            path
        };
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/catalog/discover`.
    pub async fn catalog_discover(&self, req: &DiscoverRequest) -> CliResult<DiscoverResponse> {
        self.request_json(Method::POST, paths::CATALOG_DISCOVER, &[], Some(req))
            .await
    }

    // ---- security scopes ---------------------------------------------------

    /// `POST /v1/security/scopes`.
    pub async fn security_scope_create(&self, req: &CreateScopeRequest) -> CliResult<ScopeView> {
        self.request_json(Method::POST, paths::SCOPES, &[], Some(req))
            .await
    }

    /// `GET /v1/security/scopes/{scope_id}`.
    pub async fn security_scope_show(
        &self,
        scope_id: &ScopeId,
        revision: Option<RevisionNumber>,
    ) -> CliResult<ScopeView> {
        let path = format!("/v1/security/scopes/{scope_id}");
        let mut query = Vec::new();
        if let Some(rev) = revision {
            query.push(("revision", rev.0.to_string()));
        }
        self.request_json::<(), _>(Method::GET, &path, &query, None)
            .await
    }

    /// `POST /v1/security/scopes/{scope_id}/approve`.
    pub async fn security_scope_approve(
        &self,
        scope_id: &ScopeId,
        req: &ApproveScopeRequest,
    ) -> CliResult<ScopeView> {
        let path = format!("/v1/security/scopes/{scope_id}/approve");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/security/scopes/{scope_id}/revoke`.
    pub async fn security_scope_revoke(&self, scope_id: &ScopeId) -> CliResult<ScopeView> {
        let path = format!("/v1/security/scopes/{scope_id}/revoke");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    // ---- routing -----------------------------------------------------------

    /// `POST /v1/routing/simulate`.
    pub async fn routing_simulate(
        &self,
        req: &SimulateRoutingRequest,
    ) -> CliResult<SimulateRoutingResponse> {
        self.request_json(Method::POST, paths::ROUTING_SIMULATE, &[], Some(req))
            .await
    }

    /// `GET /v1/runs/{run_id}/tasks/{task_id}/routing`.
    pub async fn routing_explain(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
    ) -> CliResult<RoutingExplanation> {
        let path = format!("/v1/runs/{run_id}/tasks/{task_id}/routing");
        self.request_json::<(), _>(Method::GET, &path, &[], None)
            .await
    }

    // ---- runs --------------------------------------------------------------

    /// `POST /v1/runs`.
    pub async fn runs_create(&self, req: &CreateRunRequest) -> CliResult<CreateRunResponse> {
        self.request_json(Method::POST, paths::RUNS, &[], Some(req))
            .await
    }

    /// `GET /v1/runs`.
    pub async fn runs_list(&self, q: &RunListQuery) -> CliResult<RunList> {
        let mut query = Vec::new();
        if let Some(p) = &q.project {
            query.push(("project", p.to_string()));
        }
        if let Some(s) = &q.state {
            let state_str = serde_json::to_string(s)
                .unwrap_or_default()
                .trim_matches('"')
                .to_owned();
            query.push(("state", state_str));
        }
        if let Some(limit) = q.limit {
            query.push(("limit", limit.to_string()));
        }
        self.request_json::<(), _>(Method::GET, paths::RUNS, &query, None)
            .await
    }

    /// `GET /v1/runs/{run_id}`.
    pub async fn run_status(&self, run_id: &RunId) -> CliResult<RunStatus> {
        let path = format!("/v1/runs/{run_id}");
        self.request_json::<(), _>(Method::GET, &path, &[], None)
            .await
    }

    /// `GET /v1/runs/{run_id}/logs`.
    pub async fn run_logs(&self, run_id: &RunId, q: &LogsQuery) -> CliResult<LogsResponse> {
        let path = format!("/v1/runs/{run_id}/logs");
        let mut query = Vec::new();
        if let Some(agent) = &q.agent {
            query.push(("agent", agent.to_string()));
        }
        if let Some(after) = q.after {
            query.push(("after", after.to_string()));
        }
        if let Some(limit) = q.limit {
            query.push(("limit", limit.to_string()));
        }
        self.request_json::<(), _>(Method::GET, &path, &query, None)
            .await
    }

    /// `POST /v1/runs/{run_id}/agents/{agent_id}/messages`.
    pub async fn run_send_message(
        &self,
        run_id: &RunId,
        agent_id: &WorkerId,
        req: &OperatorMessageRequest,
    ) -> CliResult<MessageAccepted> {
        let path = format!("/v1/runs/{run_id}/agents/{agent_id}/messages");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/runs/{run_id}/pause`.
    pub async fn run_pause(&self, run_id: &RunId) -> CliResult<RunControlResponse> {
        let path = format!("/v1/runs/{run_id}/pause");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/runs/{run_id}/resume`.
    pub async fn run_resume(&self, run_id: &RunId) -> CliResult<RunControlResponse> {
        let path = format!("/v1/runs/{run_id}/resume");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/runs/{run_id}/stop`.
    pub async fn run_stop(
        &self,
        run_id: &RunId,
        req: &StopRunRequest,
    ) -> CliResult<RunControlResponse> {
        let path = format!("/v1/runs/{run_id}/stop");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/runs/{run_id}/cleanup`.
    pub async fn run_cleanup(&self, run_id: &RunId) -> CliResult<CleanupResponse> {
        let path = format!("/v1/runs/{run_id}/cleanup");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `GET /v1/runs/{run_id}/usage`.
    pub async fn run_usage(&self, run_id: &RunId) -> CliResult<RunUsage> {
        self.run_usage_by(run_id, None).await
    }

    /// `GET /v1/runs/{run_id}/usage?by=`.
    pub async fn run_usage_by(
        &self,
        run_id: &RunId,
        by: Option<rookery_core::api::operator::UsageGrouping>,
    ) -> CliResult<RunUsage> {
        let path = format!("/v1/runs/{run_id}/usage");
        let mut query = Vec::new();
        if let Some(by) = by {
            let v = serde_json::to_string(&by)
                .unwrap_or_default()
                .trim_matches('"')
                .to_owned();
            query.push(("by", v));
        }
        self.request_json::<(), _>(Method::GET, &path, &query, None)
            .await
    }

    // ---- resilience (Task 12) ----------------------------------------------

    /// `GET /v1/routes/health`.
    pub async fn routes_health(&self) -> CliResult<rookery_core::api::operator::RoutesHealth> {
        self.request_json::<(), _>(Method::GET, paths::ROUTES_HEALTH, &[], None)
            .await
    }

    /// `GET /v1/pools`.
    pub async fn pools(&self) -> CliResult<rookery_core::api::operator::PoolList> {
        self.request_json::<(), _>(Method::GET, paths::POOLS, &[], None)
            .await
    }

    /// `GET /v1/runs/{run_id}/recovery`.
    pub async fn run_recovery(
        &self,
        run_id: &RunId,
    ) -> CliResult<rookery_core::api::operator::RunRecovery> {
        let path = format!("/v1/runs/{run_id}/recovery");
        self.request_json::<(), _>(Method::GET, &path, &[], None)
            .await
    }

    /// `POST /v1/runs/{run_id}/tasks/{task_id}/recovery/resume`.
    pub async fn recovery_resume(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        req: &rookery_core::api::operator::ResumeRecoveryRequest,
    ) -> CliResult<rookery_core::api::operator::RecoveryActionResponse> {
        let path = format!("/v1/runs/{run_id}/tasks/{task_id}/recovery/resume");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/recovery/simulate`.
    pub async fn recovery_simulate(
        &self,
        req: &rookery_core::api::operator::SimulateRecoveryRequest,
    ) -> CliResult<rookery_core::api::operator::SimulateRecoveryResponse> {
        self.request_json(Method::POST, paths::RECOVERY_SIMULATE, &[], Some(req))
            .await
    }

    /// `POST /v1/runs/{run_id}/lead/replace`.
    pub async fn replace_lead(
        &self,
        run_id: &RunId,
        req: &rookery_core::api::operator::ReplaceLeadRequest,
    ) -> CliResult<rookery_core::api::operator::RecoveryActionResponse> {
        let path = format!("/v1/runs/{run_id}/lead/replace");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/runs/{run_id}/tasks/{task_id}/reviewer/replace`.
    pub async fn replace_reviewer(
        &self,
        run_id: &RunId,
        task_id: &TaskId,
        req: &rookery_core::api::operator::ReplaceReviewerRequest,
    ) -> CliResult<rookery_core::api::operator::RecoveryActionResponse> {
        let path = format!("/v1/runs/{run_id}/tasks/{task_id}/reviewer/replace");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/plans/{plan_id}/reviewer/replace`.
    pub async fn replace_plan_reviewer(
        &self,
        plan_id: &PlanId,
        req: &rookery_core::api::operator::ReplacePlanReviewerRequest,
    ) -> CliResult<rookery_core::api::operator::RecoveryActionResponse> {
        let path = format!("/v1/plans/{plan_id}/reviewer/replace");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/tasks/{task_id}/criteria/{criterion_id}/waive`.
    pub async fn criteria_waive(
        &self,
        task_id: &TaskId,
        criterion: &rookery_core::ids::CriterionId,
        req: &rookery_core::api::operator::WaiveCriterionRequest,
    ) -> CliResult<rookery_core::api::operator::TaskActionResponse> {
        let path = format!("/v1/tasks/{task_id}/criteria/{criterion}/waive");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/tasks/{task_id}/criteria/recheck`.
    pub async fn criteria_recheck(
        &self,
        task_id: &TaskId,
    ) -> CliResult<rookery_core::api::operator::TaskActionResponse> {
        let path = format!("/v1/tasks/{task_id}/criteria/recheck");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/tasks/{task_id}/resume`.
    pub async fn task_resume(
        &self,
        task_id: &TaskId,
    ) -> CliResult<rookery_core::api::operator::TaskActionResponse> {
        let path = format!("/v1/tasks/{task_id}/resume");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `GET /v1/runs/{run_id}/decisions`.
    pub async fn run_decisions(&self, run_id: &RunId) -> CliResult<DecisionList> {
        let path = format!("/v1/runs/{run_id}/decisions");
        self.request_json::<(), _>(Method::GET, &path, &[], None)
            .await
    }

    // ---- plans -------------------------------------------------------------

    /// `POST /v1/plans`.
    pub async fn plans_create(&self, req: &CreatePlanRequest) -> CliResult<PlanView> {
        self.request_json(Method::POST, paths::PLANS, &[], Some(req))
            .await
    }

    /// `GET /v1/plans/{plan_id}`.
    pub async fn plan_show(&self, plan_id: &PlanId) -> CliResult<PlanView> {
        let path = format!("/v1/plans/{plan_id}");
        self.request_json::<(), _>(Method::GET, &path, &[], None)
            .await
    }

    /// `POST /v1/plans/{plan_id}/review`.
    pub async fn plan_review(&self, plan_id: &PlanId) -> CliResult<PlanView> {
        let path = format!("/v1/plans/{plan_id}/review");
        self.request_json::<(), _>(Method::POST, &path, &[], None)
            .await
    }

    /// `POST /v1/plans/{plan_id}/questions/{question_id}/answer`.
    pub async fn plan_answer(
        &self,
        plan_id: &PlanId,
        question_id: &QuestionId,
        req: &AnswerQuestionRequest,
    ) -> CliResult<AnswerQuestionResponse> {
        let path = format!("/v1/plans/{plan_id}/questions/{question_id}/answer");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    /// `POST /v1/plans/{plan_id}/approve`.
    pub async fn plan_approve(
        &self,
        plan_id: &PlanId,
        req: &ApprovePlanRequest,
    ) -> CliResult<ApprovalView> {
        let path = format!("/v1/plans/{plan_id}/approve");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    // ---- approvals ---------------------------------------------------------

    /// `GET /v1/approvals`.
    pub async fn approvals_list(
        &self,
        state: Option<&str>,
        run: Option<&RunId>,
    ) -> CliResult<ApprovalList> {
        let mut query = Vec::new();
        if let Some(s) = state {
            query.push(("state", s.to_owned()));
        }
        if let Some(r) = run {
            query.push(("run", r.to_string()));
        }
        self.request_json::<(), _>(Method::GET, paths::APPROVALS, &query, None)
            .await
    }

    /// `POST /v1/approvals/{approval_id}/resolve`.
    pub async fn approval_resolve(
        &self,
        approval_id: &ApprovalId,
        req: &ResolveApprovalRequest,
    ) -> CliResult<ApprovalView> {
        let path = format!("/v1/approvals/{approval_id}/resolve");
        self.request_json(Method::POST, &path, &[], Some(req)).await
    }

    // ---- SSE streams -------------------------------------------------------

    /// Stream SSE events from `GET /v1/runs/{run_id}/agents/{agent_id}/attach`.
    pub async fn stream_agent_attach<F>(
        &self,
        run_id: &RunId,
        agent_id: &WorkerId,
        last_event_id: Option<u64>,
        max_events: Option<usize>,
        on_event: F,
    ) -> CliResult<usize>
    where
        F: FnMut(Event) -> CliResult<()>,
    {
        let path = format!("/v1/runs/{run_id}/agents/{agent_id}/attach");
        self.stream_sse(&path, &[], last_event_id, max_events, on_event)
            .await
    }

    /// Stream SSE events from `GET /v1/events`.
    pub async fn stream_events<F>(
        &self,
        q: &EventStreamQuery,
        last_event_id: Option<u64>,
        max_events: Option<usize>,
        on_event: F,
    ) -> CliResult<usize>
    where
        F: FnMut(Event) -> CliResult<()>,
    {
        let mut query = Vec::new();
        if let Some(run) = &q.run {
            query.push(("run", run.to_string()));
        }
        self.stream_sse(paths::EVENTS, &query, last_event_id, max_events, on_event)
            .await
    }

    async fn stream_sse<F>(
        &self,
        path: &str,
        query: &[(&str, String)],
        last_event_id: Option<u64>,
        max_events: Option<usize>,
        mut on_event: F,
    ) -> CliResult<usize>
    where
        F: FnMut(Event) -> CliResult<()>,
    {
        let url = self.build_url(path, query)?;
        let mut headers = self.auth_headers()?;
        headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
        if let Some(id) = last_event_id {
            if let Ok(v) = HeaderValue::from_str(&id.to_string()) {
                headers.insert("last-event-id", v);
            }
        }

        let mut resp = self
            .sse_http
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(map_transport_error)?;

        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.map_err(map_transport_error)?;
            return Err(decode_api_error(status, &bytes));
        }

        let mut parser = SseParser::default();
        let mut count = 0usize;

        while let Some(chunk) = resp.chunk().await.map_err(map_transport_error)? {
            let frames = parser.push(&chunk)?;
            for data in frames {
                let event: Event = serde_json::from_str(&data).map_err(|e| {
                    CliError::Failure(format!(
                        "malformed SSE event JSON from `{path}`: {e} (payload: {})",
                        redact(&data)
                    ))
                })?;
                on_event(event)?;
                count += 1;
                if let Some(limit) = max_events {
                    if count >= limit {
                        return Ok(count);
                    }
                }
            }
        }

        // Flush any final frame if stream closed without trailing blank line.
        if let Some(data) = parser.finish() {
            let event: Event = serde_json::from_str(&data).map_err(|e| {
                CliError::Failure(format!(
                    "malformed trailing SSE event JSON from `{path}`: {e}"
                ))
            })?;
            on_event(event)?;
            count += 1;
        }

        Ok(count)
    }
}

/// Incremental Server-Sent Events parser extracting `data:` payloads.
#[derive(Debug, Default)]
struct SseParser {
    buf: Vec<u8>,
    data_lines: Vec<String>,
}

impl SseParser {
    fn push(&mut self, bytes: &[u8]) -> CliResult<Vec<String>> {
        self.buf.extend_from_slice(bytes);
        if self.buf.len() > MAX_SSE_LINE_BYTES {
            return Err(CliError::Failure(
                "SSE stream exceeded maximum buffered frame size".into(),
            ));
        }
        let mut emitted = Vec::new();
        while let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            let mut line_bytes: Vec<u8> = self.buf.drain(..=pos).collect();
            if line_bytes.ends_with(b"\n") {
                line_bytes.pop();
            }
            if line_bytes.ends_with(b"\r") {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if line.is_empty() {
                if !self.data_lines.is_empty() {
                    emitted.push(self.data_lines.join("\n"));
                    self.data_lines.clear();
                }
            } else if line.starts_with(':') {
                // SSE comment / keepalive.
            } else if let Some(rest) = line.strip_prefix("data:") {
                let value = rest.strip_prefix(' ').unwrap_or(rest);
                self.data_lines.push(value.to_owned());
            }
        }
        Ok(emitted)
    }

    fn finish(&mut self) -> Option<String> {
        if self.data_lines.is_empty() {
            None
        } else {
            let out = self.data_lines.join("\n");
            self.data_lines.clear();
            Some(out)
        }
    }
}

fn map_transport_error(err: reqwest::Error) -> CliError {
    let msg = redact(&err.to_string()).into_owned();
    if err.is_connect() || err.is_timeout() || err.is_request() {
        CliError::DaemonUnavailable(format!("cannot reach rookery daemon: {msg}"))
    } else {
        CliError::Failure(format!("HTTP transport error: {msg}"))
    }
}

fn decode_api_error(status: StatusCode, body: &[u8]) -> CliError {
    if let Ok(api_err) = serde_json::from_slice::<ApiError>(body) {
        return CliError::from_api(api_err);
    }
    let code = match status {
        StatusCode::BAD_REQUEST => ErrorCode::BadRequest,
        StatusCode::UNAUTHORIZED => ErrorCode::Unauthorized,
        StatusCode::FORBIDDEN => ErrorCode::Forbidden,
        StatusCode::NOT_FOUND => ErrorCode::NotFound,
        StatusCode::CONFLICT => ErrorCode::Conflict,
        StatusCode::PAYLOAD_TOO_LARGE => ErrorCode::PayloadTooLarge,
        StatusCode::UNPROCESSABLE_ENTITY => ErrorCode::InvalidConfig,
        StatusCode::TOO_MANY_REQUESTS => ErrorCode::RateLimited,
        StatusCode::SERVICE_UNAVAILABLE => ErrorCode::DependencyUnavailable,
        _ => ErrorCode::Internal,
    };
    let text = redact(&String::from_utf8_lossy(body)).trim().to_owned();
    let message = if text.is_empty() {
        format!("daemon returned HTTP {}", status.as_u16())
    } else {
        format!("daemon returned HTTP {}: {text}", status.as_u16())
    };
    CliError::Api(ApiError {
        code,
        message,
        details: None,
    })
}
