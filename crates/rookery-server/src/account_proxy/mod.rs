//! Loopback account proxy: the tier 1 in-session switch of spec 7.7.
//!
//! A pooled worker whose harness is verified proxy-compatible sends its
//! provider API traffic to a per-worker loopback listener. The proxy
//! authenticates the worker's daemon-issued token, picks the pool member that
//! serves each request ([`switch::choose_member`]), swaps in that member's
//! credential, and streams the response back. The native session continues
//! when the serving account changes.
//!
//! Rules (spec 7.7, `docs/contracts/account-proxy.md`):
//! - Loopback only; per-worker tokens compared in constant time.
//! - Local-only projects are refused at bind time and on every request.
//! - Credentials live in [`SecretString`]s (zeroized on drop). They are
//!   never logged, persisted, put in argv or URLs, or echoed in an error
//!   body; upstream error bodies are scrubbed of them.
//! - Tokens are never refreshed and login state is never changed. A member
//!   whose credential expires within 60 s is not eligible.
//! - A typed quota 429 is retried once on the next member, only before any
//!   response byte reached the worker. Nothing is retried once streaming
//!   began.
//! - When no member can serve, the proxy reports `FallBackToRoute` to its
//!   sink and the scheduler applies the tier 2/3 route switch at the next
//!   checkpoint (ruling R21). Work is never dropped.
//!
//! Every harness is [`ProxyCompat::Unverified`] (live gate unverified), so
//! tier 1 stays inactive until a harness is verified live.

pub mod credentials;
pub mod switch;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use futures::FutureExt;
use rookery_core::config::{AccountPool, ProfileBinding, ResiliencePolicy};
use rookery_core::domain::budget::UsageRecord;
use rookery_core::domain::event::EventKind;
use rookery_core::domain::provider::{Actor, BillingMode, HarnessKind};
use rookery_core::ids::{AttemptId, PoolName, ProfileName, RouteId, RunId, TaskId, WorkerId};
use rookery_core::redact::{register_secret, unregister_secret};
use rookery_core::resilience::{
    parse_retry_after, AccountUsage, BucketScope, Confidence, IncidentReport, QuotaBucket,
    ResetSource, UsageKey,
};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::adapter::{AccountProxyEndpoint, FailureClass};
use rookery_core::traits::store::RuntimeRecordStore;
use rookery_core::traits::Clock;
use rookery_store::SqliteStore;
use tokio::sync::RwLock;
use url::Url;
use zeroize::Zeroize;

use crate::events::EventBus;
use crate::health::Registry;
use crate::state::DaemonConfigState;

#[cfg(any(test, feature = "test-seams"))]
pub use credentials::FakeCredentialSource;
pub use credentials::{CredentialHeader, CredentialSource, LoadedCredential, LoginStoreSource};
pub use switch::{choose_member, FallbackReason, MemberChoice, UsageFraction};

/// Largest request body the proxy buffers (needed to retry once).
const MAX_REQUEST_BYTES: usize = 32 * 1024 * 1024;
/// Largest upstream error body the proxy buffers and scrubs.
const MAX_ERROR_BYTES: usize = 256 * 1024;

// ---- secrets ----------------------------------------------------------------

/// A secret held in memory only. `Debug` and `Display` print `[redacted]`;
/// the buffer is zeroized on drop (ruling R6). It is deliberately neither
/// `Serialize` nor `Deserialize`.
pub struct SecretString(String);

impl SecretString {
    /// Take ownership of a secret.
    pub fn new(secret: String) -> Self {
        Self(secret)
    }

    /// The secret itself, for the one place that must send it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl Clone for SecretString {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl PartialEq for SecretString {
    fn eq(&self, other: &Self) -> bool {
        crate::auth::ct_eq(&self.0, &other.0)
    }
}

impl Eq for SecretString {}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

impl std::fmt::Display for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

// ---- compatibility ----------------------------------------------------------

/// Whether a harness may send its traffic through the account proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyCompat {
    /// Verified live: tier 1 may be used.
    Verified,
    /// Not verified live (live gate unverified): tier 1 is never used.
    Unverified,
    /// Cannot use the proxy (local-only harnesses).
    Incompatible,
}

/// Compatibility per harness (`docs/contracts/account-proxy.md`). Only a
/// live attended check may move an entry to `Verified`.
pub const PROXY_COMPAT: [(HarnessKind, ProxyCompat); 5] = [
    // Documented ANTHROPIC_BASE_URL + ANTHROPIC_AUTH_TOKEN; subscription
    // traffic through a gateway not verified (live gate unverified).
    (HarnessKind::ClaudeCode, ProxyCompat::Unverified),
    // Documented openai_base_url; ChatGPT-login traffic through a proxy not
    // verified (live gate unverified).
    (HarnessKind::Codex, ProxyCompat::Unverified),
    // Not researched (live gate unverified).
    (HarnessKind::Antigravity, ProxyCompat::Unverified),
    // Local endpoints only: pools hold cloud accounts.
    (HarnessKind::QwenCode, ProxyCompat::Incompatible),
    (HarnessKind::Opencode, ProxyCompat::Incompatible),
];

/// Compatibility of `harness`; a harness missing from the table is unverified.
pub fn compat(harness: HarnessKind) -> ProxyCompat {
    PROXY_COMPAT
        .iter()
        .find(|(h, _)| *h == harness)
        .map_or(ProxyCompat::Unverified, |(_, c)| *c)
}

/// The provider endpoint a harness talks to by default (live gate
/// unverified for Codex's ChatGPT backend).
pub fn default_upstream(harness: HarnessKind) -> Option<Url> {
    match harness {
        HarnessKind::ClaudeCode => Url::parse("https://api.anthropic.com").ok(),
        HarnessKind::Codex => Url::parse("https://api.openai.com/v1").ok(),
        _ => None,
    }
}

// ---- errors and handles -------------------------------------------------------

/// Account proxy errors. Messages name profiles and harnesses, never secrets.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProxyError {
    /// The harness is not verified proxy-compatible.
    #[error("harness {0} is not verified for the account proxy (live gate unverified)")]
    Unverified(HarnessKind),
    /// Local-only projects never use the account proxy.
    #[error("local-only projects never use the account proxy")]
    LocalOnly,
    /// No such pool in trusted machine config, or a member is unbound.
    #[error("account pool `{0}` is not configured")]
    UnknownPool(PoolName),
    /// The pool disallows in-session switching.
    #[error("account pool `{0}` does not allow in-session switching")]
    InSessionDisabled(PoolName),
    /// The listener was not bound to loopback.
    #[error("the account proxy binds loopback only")]
    NotLoopback,
    /// The upstream URL is not http(s).
    #[error("the account proxy upstream must be an http(s) URL")]
    BadUpstream,
    /// A member's credential could not be loaded (missing, unreadable,
    /// unknown expiry).
    #[error("credential for profile `{0}` is unavailable")]
    CredentialUnavailable(ProfileName),
    /// The worker already has a proxy.
    #[error("worker {0} already has an account proxy")]
    AlreadyBound(WorkerId),
    /// The listener could not be bound.
    #[error("account proxy listener failed: {0}")]
    Bind(String),
}

/// What the proxy needs to know about the worker it serves.
#[derive(Debug, Clone)]
pub struct WorkerContext {
    /// Run.
    pub run: RunId,
    /// Task.
    pub task: Option<TaskId>,
    /// Settlement key of the launch, when already known (see
    /// [`AccountProxy::set_attempt`]).
    pub attempt: Option<AttemptId>,
    /// The project is local-only (refused).
    pub local_only: bool,
    /// The member the worker was launched on.
    pub start: Option<ProfileName>,
    /// Billing mode of the launch route.
    pub billing_mode: BillingMode,
    /// The route of each member on the launch route's model, for usage
    /// attribution.
    pub member_routes: BTreeMap<ProfileName, RouteId>,
    /// The run's resilience policy (cooldown lengths).
    pub policy: ResiliencePolicy,
}

/// A bound per-worker proxy.
#[derive(Debug)]
pub struct ProxyHandle {
    /// Loopback listener (`127.0.0.1:<port>`).
    pub endpoint: SocketAddr,
    /// Token the worker presents; passed only through the command
    /// environment (`AccountProxyEndpoint`), never argv.
    pub worker_token: SecretString,
}

impl ProxyHandle {
    /// The assignment field the adapter maps to harness variables.
    pub fn assignment_endpoint(&self) -> AccountProxyEndpoint {
        AccountProxyEndpoint {
            base_url: format!("http://{}", self.endpoint),
            token: self.worker_token.expose().to_owned(),
        }
    }
}

// ---- sink -------------------------------------------------------------------------

/// One proxied response, attributed to the member that served it.
#[derive(Debug, Clone, PartialEq)]
pub struct ServedObservation {
    /// Worker.
    pub worker: WorkerId,
    /// Run.
    pub run: RunId,
    /// Task.
    pub task: Option<TaskId>,
    /// Settlement key of the launch (or of the binding before it is known).
    pub attempt: AttemptId,
    /// Member that served the request.
    pub member: ProfileName,
    /// That member's route on the launch model, if any.
    pub route: Option<RouteId>,
    /// Billing mode of the launch route.
    pub billing_mode: BillingMode,
    /// Per-worker request sequence number (idempotency key part).
    pub seq: u64,
    /// The member's reported quota fraction, if the response carried one.
    pub used_fraction: Option<f64>,
    /// Growth of that fraction since the proxy last saw this member, in
    /// basis points of the quota window (the member's quota debit).
    pub quota_delta_bp: Option<u64>,
    /// Upstream status.
    pub status: u16,
    /// When observed.
    pub observed_at: Timestamp,
}

/// Something the proxy did that the daemon records.
#[derive(Debug, Clone, PartialEq)]
pub enum ProxyEvent {
    /// A response was served.
    Served(ServedObservation),
    /// Later requests of a worker go to another member.
    Switched {
        /// Worker.
        worker: WorkerId,
        /// Run.
        run: RunId,
        /// Old account label (never a credential).
        from: String,
        /// New account label (never a credential).
        to: String,
        /// Why.
        reason: String,
    },
    /// Tier 1 cannot continue for this worker.
    FellBack {
        /// Worker.
        worker: WorkerId,
        /// Run.
        run: RunId,
        /// Pool.
        pool: PoolName,
        /// Why.
        reason: FallbackReason,
    },
}

/// Receives proxy events.
#[async_trait]
pub trait ProxySink: Send + Sync {
    /// Record one event.
    async fn record(&self, event: ProxyEvent);
}

/// The production sink: usage through the existing idempotent ledger path
/// (`record_usage_once`), switches and fallbacks as daemon events, and
/// fallbacks flagged for the scheduler's next checkpoint.
///
/// No double counting: a proxy row carries only `quota_units` (the
/// member's quota growth) under the key `proxy:<worker>:<seq>`; tokens and
/// cost come only from the harness's per-turn report under its own keys,
/// and the scheduler drops `quota_units`/`quota_used_bp` from the harness
/// report of a proxied worker.
pub struct LedgerSink {
    store: Arc<SqliteStore>,
    events: Arc<EventBus>,
    fallbacks: Arc<Mutex<HashSet<WorkerId>>>,
}

impl LedgerSink {
    /// `fallbacks` is shared with the scheduler, which consumes it at turn end.
    pub fn new(
        store: Arc<SqliteStore>,
        events: Arc<EventBus>,
        fallbacks: Arc<Mutex<HashSet<WorkerId>>>,
    ) -> Self {
        Self {
            store,
            events,
            fallbacks,
        }
    }
}

#[async_trait]
impl ProxySink for LedgerSink {
    async fn record(&self, event: ProxyEvent) {
        match event {
            ProxyEvent::Served(o) => {
                let Some(delta) = o.quota_delta_bp.filter(|d| *d > 0) else {
                    return;
                };
                let record = UsageRecord {
                    run_id: o.run,
                    task_id: o.task,
                    worker_id: Some(o.worker),
                    route: o.route,
                    billing_mode: o.billing_mode,
                    input_tokens: None,
                    output_tokens: None,
                    spend: None,
                    wall_ms: None,
                    local_compute_ms: None,
                    plan_review: false,
                    recorded_at: o.observed_at,
                    cached_input_tokens: None,
                    image_units: None,
                    tool_calls: None,
                    quota_units: Some(delta),
                    cumulative: false,
                    attempt: Some(o.attempt),
                    session_id: None,
                    session_totals: None,
                };
                let key = UsageKey {
                    attempt: o.attempt,
                    provider_event: format!("proxy:{}:{}", o.worker, o.seq),
                };
                let _ = self.store.record_usage_once(&record, &key).await;
            }
            ProxyEvent::Switched {
                worker,
                run,
                from,
                to,
                reason,
            } => {
                let _ = self
                    .events
                    .emit(
                        Some(run),
                        Actor::Daemon,
                        EventKind::Diagnostic {
                            level: "info".into(),
                            message: format!(
                                "account proxy: worker {worker} switched in session from account {from} to account {to} ({reason})"
                            ),
                        },
                    )
                    .await;
            }
            ProxyEvent::FellBack {
                worker,
                run,
                pool,
                reason,
            } => {
                self.fallbacks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(worker);
                let _ = self
                    .events
                    .emit(
                        Some(run),
                        Actor::Daemon,
                        EventKind::Diagnostic {
                            level: "warn".into(),
                            message: format!(
                                "account proxy: worker {worker} cannot continue in session on pool {pool} ({reason}); its task moves to another route at its next checkpoint"
                            ),
                        },
                    )
                    .await;
            }
        }
    }
}

// ---- proxy ------------------------------------------------------------------------

struct Inner {
    config: Arc<RwLock<DaemonConfigState>>,
    creds: Arc<dyn CredentialSource>,
    health: Arc<Registry>,
    sink: Arc<dyn ProxySink>,
    clock: Arc<dyn Clock>,
    client: reqwest::Client,
    /// Latest reported fraction per member (shared by every worker).
    usage: Mutex<BTreeMap<ProfileName, f64>>,
    /// Members with a typed quota exhaustion, until when.
    hard: Mutex<BTreeMap<ProfileName, Timestamp>>,
}

struct WorkerProxy {
    inner: Arc<Inner>,
    worker: WorkerId,
    pool: PoolName,
    upstream: Url,
    token: SecretString,
    ctx: WorkerContext,
    local_only: AtomicBool,
    attempt: Mutex<AttemptId>,
    current: Mutex<Option<ProfileName>>,
    seq: AtomicU64,
    fell_back: AtomicBool,
}

struct Bound {
    proxy: Arc<WorkerProxy>,
    task: tokio::task::JoinHandle<()>,
}

/// The daemon's account proxy: one loopback listener per bound worker.
pub struct AccountProxy {
    inner: Arc<Inner>,
    workers: Mutex<HashMap<WorkerId, Bound>>,
    #[cfg(feature = "test-seams")]
    compat_override: Mutex<BTreeMap<HarnessKind, ProxyCompat>>,
}

impl std::fmt::Debug for AccountProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let bound = self.workers.lock().map(|w| w.len()).unwrap_or(0);
        f.debug_struct("AccountProxy")
            .field("bound_workers", &bound)
            .finish_non_exhaustive()
    }
}

impl Drop for AccountProxy {
    fn drop(&mut self) {
        let workers = std::mem::take(&mut *self.workers.lock().unwrap_or_else(|e| e.into_inner()));
        for (_, b) in workers {
            b.task.abort();
            unregister_secret(b.proxy.token.expose());
        }
    }
}

impl AccountProxy {
    /// A proxy over trusted machine config, a credential source, the health
    /// registry (cooldowns) and an event sink.
    pub fn new(
        config: Arc<RwLock<DaemonConfigState>>,
        creds: Arc<dyn CredentialSource>,
        health: Arc<Registry>,
        sink: Arc<dyn ProxySink>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProxyError> {
        // No redirects (a credential never follows one) and no environment
        // proxy (a credential never leaves through an HTTP_PROXY).
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| ProxyError::Bind("http client".into()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                creds,
                health,
                sink,
                clock,
                client,
                usage: Mutex::new(BTreeMap::new()),
                hard: Mutex::new(BTreeMap::new()),
            }),
            workers: Mutex::new(HashMap::new()),
            #[cfg(feature = "test-seams")]
            compat_override: Mutex::new(BTreeMap::new()),
        })
    }

    /// Test seam: treat `harness` as `compat` (the const table stays the
    /// production source).
    #[cfg(feature = "test-seams")]
    pub fn set_compat_for_tests(&self, harness: HarnessKind, compat: ProxyCompat) {
        self.compat_override
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(harness, compat);
    }

    /// Compatibility as this proxy applies it.
    pub fn compat_of(&self, harness: HarnessKind) -> ProxyCompat {
        #[cfg(feature = "test-seams")]
        if let Some(c) = self
            .compat_override
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&harness)
        {
            return *c;
        }
        compat(harness)
    }

    /// Bind a loopback listener for `worker`, serving from `pool`. Refuses a
    /// local-only project, an unknown pool, a pool without in-session
    /// switching and any member whose harness is not `Verified`.
    pub async fn bind_worker(
        &self,
        worker: WorkerId,
        pool: PoolName,
        upstream: Url,
        ctx: WorkerContext,
    ) -> Result<ProxyHandle, ProxyError> {
        if ctx.local_only {
            return Err(ProxyError::LocalOnly);
        }
        if !matches!(upstream.scheme(), "http" | "https") {
            return Err(ProxyError::BadUpstream);
        }
        {
            let cfg = self.inner.config.read().await;
            let p = cfg
                .machine
                .account_pools
                .get(&pool)
                .ok_or_else(|| ProxyError::UnknownPool(pool.clone()))?;
            if !p.in_session {
                return Err(ProxyError::InSessionDisabled(pool.clone()));
            }
            for m in &p.members {
                let b = cfg
                    .machine
                    .bindings
                    .get(m)
                    .ok_or_else(|| ProxyError::UnknownPool(pool.clone()))?;
                if self.compat_of(b.harness) != ProxyCompat::Verified {
                    return Err(ProxyError::Unverified(b.harness));
                }
            }
        }
        if self
            .workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&worker)
        {
            return Err(ProxyError::AlreadyBound(worker));
        }
        let listener =
            tokio::net::TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                .await
                .map_err(|e| ProxyError::Bind(e.kind().to_string()))?;
        let endpoint = listener
            .local_addr()
            .map_err(|e| ProxyError::Bind(e.kind().to_string()))?;
        if !endpoint.ip().is_loopback() {
            return Err(ProxyError::NotLoopback);
        }
        let token = SecretString::new(format!(
            "rkp_{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        ));
        register_secret(token.expose());
        let proxy = Arc::new(WorkerProxy {
            inner: Arc::clone(&self.inner),
            worker,
            pool,
            upstream,
            token: token.clone(),
            local_only: AtomicBool::new(ctx.local_only),
            attempt: Mutex::new(ctx.attempt.unwrap_or_default()),
            current: Mutex::new(ctx.start.clone()),
            seq: AtomicU64::new(0),
            fell_back: AtomicBool::new(false),
            ctx,
        });
        let app = Router::new()
            .fallback(handle)
            .with_state(Arc::clone(&proxy));
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        self.workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(worker, Bound { proxy, task });
        Ok(ProxyHandle {
            endpoint,
            worker_token: token,
        })
    }

    /// Stop a worker's listener and revoke its token.
    pub fn unbind_worker(&self, worker: WorkerId) {
        let removed = self
            .workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&worker);
        if let Some(b) = removed {
            b.task.abort();
            unregister_secret(b.proxy.token.expose());
        }
    }

    /// Whether `worker` has a proxy.
    pub fn is_bound(&self, worker: WorkerId) -> bool {
        self.workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&worker)
    }

    /// Record the launch's settlement key once it is known.
    pub fn set_attempt(&self, worker: WorkerId, attempt: AttemptId) {
        if let Some(b) = self
            .workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&worker)
        {
            *b.proxy.attempt.lock().unwrap_or_else(|e| e.into_inner()) = attempt;
        }
    }

    /// Mark a bound worker's project local-only (scope narrowed during the
    /// run): every later request is refused.
    pub fn set_local_only(&self, worker: WorkerId, local_only: bool) {
        if let Some(b) = self
            .workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&worker)
        {
            b.proxy.local_only.store(local_only, Ordering::SeqCst);
        }
    }

    /// The member currently serving `worker`.
    pub fn current_member(&self, worker: WorkerId) -> Option<ProfileName> {
        self.workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&worker)
            .and_then(|b| {
                b.proxy
                    .current
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            })
    }

    /// Latest reported quota fraction per member.
    pub fn usage(&self) -> BTreeMap<ProfileName, UsageFraction> {
        self.inner
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

// ---- request handling -------------------------------------------------------------

fn generic(status: StatusCode, kind: &str, message: &str) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::json!({"type": "error", "error": {"type": kind, "message": message}})
            .to_string(),
    )
        .into_response()
}

fn unavailable() -> Response {
    generic(
        StatusCode::SERVICE_UNAVAILABLE,
        "api_error",
        "account proxy: no pool account can serve this request",
    )
}

fn upstream_failed() -> Response {
    generic(
        StatusCode::BAD_GATEWAY,
        "api_error",
        "account proxy: upstream request failed",
    )
}

async fn handle(State(proxy): State<Arc<WorkerProxy>>, req: Request) -> Response {
    let worker = proxy.worker;
    match AssertUnwindSafe(proxy.serve(req)).catch_unwind().await {
        Ok(r) => r,
        Err(_) => {
            tracing::warn!(worker = %worker, "account proxy request handler panicked");
            upstream_failed()
        }
    }
}

/// Headers never forwarded upstream: hop-by-hop, the worker's own
/// credentials (replaced), and encodings (so error bodies can be scrubbed).
fn skip_request_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host"
            | "authorization"
            | "x-api-key"
            | "proxy-authorization"
            | "content-length"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "accept-encoding"
    )
}

fn skip_response_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "content-length"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "set-cookie"
    )
}

/// The member's quota fraction from response headers: the largest window
/// reported. Live gate unverified: these header names are not documented
/// (Claude Code's docs name only the `anthropic-ratelimit-unified-*`
/// prefix); see `docs/contracts/account-proxy.md`.
pub fn usage_fraction(headers: &HeaderMap) -> Option<f64> {
    let num = |name: &str| -> Option<f64> {
        headers
            .get(name)?
            .to_str()
            .ok()?
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
    };
    let fractions = [
        "anthropic-ratelimit-unified-5h-utilization",
        "anthropic-ratelimit-unified-7d-utilization",
    ]
    .into_iter()
    .filter_map(num);
    let percents = [
        "x-codex-primary-used-percent",
        "x-codex-secondary-used-percent",
    ]
    .into_iter()
    .filter_map(num)
    .map(|p| p / 100.0);
    fractions
        .chain(percents)
        .filter(|v| (0.0..=1.0).contains(v))
        .fold(None, |acc: Option<f64>, v| {
            Some(acc.map_or(v, |a| a.max(v)))
        })
}

/// A 429 that reports quota exhaustion, not a throttle: a typed error code
/// the adapters classify as `QuotaExhausted`, or the unified status
/// `rejected` (live gate unverified).
fn typed_quota(headers: &HeaderMap, body: &[u8], now: Timestamp) -> bool {
    if headers
        .get("anthropic-ratelimit-unified-status")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("rejected"))
    {
        return true;
    }
    let mut payload: serde_json::Value =
        serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
    if let Some(m) = payload.as_object_mut() {
        m.insert("status".into(), 429.into());
    } else {
        return false;
    }
    let (class, incident) =
        rookery_adapters::classify_error(HarnessKind::ClaudeCode, &payload, now);
    class == FailureClass::QuotaExhausted
        && incident.is_some_and(|i| i.confidence == Confidence::Typed)
}

fn replace_all(haystack: &mut Vec<u8>, needle: &[u8], with: &[u8]) {
    if needle.is_empty() {
        return;
    }
    let mut out = Vec::with_capacity(haystack.len());
    let mut i = 0;
    while i < haystack.len() {
        if haystack[i..].starts_with(needle) {
            out.extend_from_slice(with);
            i += needle.len();
        } else {
            out.push(haystack[i]);
            i += 1;
        }
    }
    haystack.zeroize();
    *haystack = out;
}

struct Buffered {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

fn copy_response_headers(from: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (k, v) in from {
        if !skip_response_header(k) {
            out.append(k.clone(), v.clone());
        }
    }
    out
}

impl Buffered {
    fn into_response(self, secrets: &[&str]) -> Response {
        let mut body = self.body;
        for s in secrets {
            replace_all(&mut body, s.as_bytes(), b"[redacted]");
        }
        let mut resp = Response::new(Body::from(body));
        *resp.status_mut() = self.status;
        *resp.headers_mut() = copy_response_headers(&self.headers);
        resp
    }
}

async fn read_capped(mut resp: reqwest::Response) -> Vec<u8> {
    let mut body = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        let room = MAX_ERROR_BYTES.saturating_sub(body.len());
        body.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if body.len() >= MAX_ERROR_BYTES {
            break;
        }
    }
    body
}

/// A member's state for one decision.
struct View {
    pool: AccountPool,
    bindings: BTreeMap<ProfileName, ProfileBinding>,
    creds: BTreeMap<ProfileName, LoadedCredential>,
    valid: BTreeSet<ProfileName>,
    cooling: BTreeSet<ProfileName>,
    usage: BTreeMap<ProfileName, f64>,
}

fn bucket_of(binding: &ProfileBinding) -> QuotaBucket {
    QuotaBucket {
        provider: binding.provider,
        account: binding.account_ref.clone(),
        model: None,
        scope: BucketScope::Account,
    }
}

fn label(binding: Option<&ProfileBinding>, profile: &ProfileName) -> String {
    binding
        .and_then(|b| b.account_ref.as_ref())
        .map_or_else(|| profile.to_string(), |a| a.to_string())
}

impl WorkerProxy {
    fn authenticated(&self, headers: &HeaderMap) -> bool {
        let presented = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .or_else(|| headers.get("x-api-key").and_then(|v| v.to_str().ok()));
        presented.is_some_and(|t| crate::auth::ct_eq(t, self.token.expose()))
    }

    async fn view(&self) -> Option<View> {
        let now = self.inner.clock.now();
        let (pool, bindings) = {
            let cfg = self.inner.config.read().await;
            let pool = cfg.machine.account_pools.get(&self.pool)?.clone();
            let bindings: BTreeMap<_, _> = pool
                .members
                .iter()
                .filter_map(|m| cfg.machine.bindings.get(m).map(|b| (m.clone(), b.clone())))
                .collect();
            (pool, bindings)
        };
        let mut creds = BTreeMap::new();
        let mut valid = BTreeSet::new();
        let mut cooling = BTreeSet::new();
        let hard = self
            .inner
            .hard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for (m, b) in &bindings {
            if let Ok(c) = self.inner.creds.load(m) {
                if c.is_valid_at(now) {
                    valid.insert(m.clone());
                }
                creds.insert(m.clone(), c);
            }
            if !self.inner.health.is_available(&bucket_of(b))
                || hard.get(m).is_some_and(|t| *t > now)
            {
                cooling.insert(m.clone());
            }
        }
        let usage = self
            .inner
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Some(View {
            pool,
            bindings,
            creds,
            valid,
            cooling,
            usage,
        })
    }

    async fn report_fallback(&self, reason: FallbackReason) {
        if !self.fell_back.swap(true, Ordering::SeqCst) {
            tracing::info!(worker = %self.worker, pool = %self.pool, "account proxy fell back to a route switch");
            self.inner
                .sink
                .record(ProxyEvent::FellBack {
                    worker: self.worker,
                    run: self.ctx.run,
                    pool: self.pool.clone(),
                    reason,
                })
                .await;
        }
    }

    /// Record what a response says about `member`.
    async fn observe(&self, view: &View, member: &ProfileName, headers: &HeaderMap, status: u16) {
        let now = self.inner.clock.now();
        let used = usage_fraction(headers);
        let delta = used.map(|u| {
            let prev = self
                .inner
                .usage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(member.clone(), u);
            prev.map_or(0, |p| ((u - p).max(0.0) * 10_000.0).round() as u64)
        });
        if let (Some(u), Some(b)) = (used, view.bindings.get(member)) {
            self.inner.health.observe_usage(
                member.clone(),
                bucket_of(b),
                AccountUsage {
                    used_fraction: Some(u),
                    observed_at: now,
                },
            );
            let point = view.pool.switch_point(b);
            if u >= point {
                let at_cap = b.usage_cap.is_some_and(|c| point >= c.max_fraction);
                let _ = self
                    .inner
                    .health
                    .record_threshold(bucket_of(b), u, point, None, &self.ctx.policy, at_cap)
                    .await;
            }
        }
        let attempt = *self.attempt.lock().unwrap_or_else(|e| e.into_inner());
        self.inner
            .sink
            .record(ProxyEvent::Served(ServedObservation {
                worker: self.worker,
                run: self.ctx.run,
                task: self.ctx.task,
                attempt,
                member: member.clone(),
                route: self.ctx.member_routes.get(member).cloned(),
                billing_mode: self.ctx.billing_mode,
                seq: self.seq.fetch_add(1, Ordering::SeqCst),
                used_fraction: used,
                quota_delta_bp: delta,
                status,
                observed_at: now,
            }))
            .await;
    }

    /// A typed quota exhaustion on `member`: no new request goes to it
    /// until the provider's reset (or the minimum cooldown), and the bucket
    /// cools down for every route.
    async fn mark_exhausted(&self, view: &View, member: &ProfileName, headers: &HeaderMap) {
        let now = self.inner.clock.now();
        let retry_after = headers
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| parse_retry_after(v, now));
        let until = retry_after
            .unwrap_or_else(|| now.add(Duration::from_secs(self.ctx.policy.min_cooldown_seconds)));
        self.inner
            .hard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(member.clone(), until);
        if let Some(b) = view.bindings.get(member) {
            let incident = IncidentReport::new(
                FailureClass::QuotaExhausted,
                Some(bucket_of(b)),
                now,
                retry_after,
                if retry_after.is_some() {
                    ResetSource::ProviderHeader
                } else {
                    ResetSource::Unknown
                },
                Confidence::Typed,
                "account proxy: provider reported quota exhaustion",
            );
            let _ = self.inner.health.record(&incident, &self.ctx.policy).await;
        }
    }

    async fn serve(self: Arc<Self>, req: Request) -> Response {
        if !self.authenticated(req.headers()) {
            return generic(
                StatusCode::UNAUTHORIZED,
                "authentication_error",
                "account proxy: authentication failed",
            );
        }
        if self.local_only.load(Ordering::SeqCst) {
            return generic(
                StatusCode::FORBIDDEN,
                "permission_error",
                "account proxy: not available for this project",
            );
        }
        let (parts, body) = req.into_parts();
        let Ok(bytes) = axum::body::to_bytes(body, MAX_REQUEST_BYTES).await else {
            return generic(
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_request_error",
                "account proxy: request too large",
            );
        };
        let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let url = format!("{}{}", self.upstream.as_str().trim_end_matches('/'), path);
        let mut exhausted = false;
        let mut retried = false;
        let mut last_429: Option<Buffered> = None;
        loop {
            let Some(view) = self.view().await else {
                return unavailable();
            };
            let secrets: Vec<&str> = view
                .creds
                .values()
                .map(|c| c.secret().expose())
                .chain([self.token.expose()])
                .collect();
            let current = self
                .current
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let member = match choose_member(
                &view.pool,
                &view.bindings,
                current.as_ref(),
                exhausted,
                &view.usage,
                &view.cooling,
                &view.valid,
            ) {
                MemberChoice::Stay => match current {
                    Some(c) => c,
                    None => return unavailable(),
                },
                MemberChoice::SwitchTo(next) => {
                    *self.current.lock().unwrap_or_else(|e| e.into_inner()) = Some(next.clone());
                    if let Some(old) = &current {
                        tracing::info!(worker = %self.worker, from = %old, to = %next, "account proxy switched member");
                        self.inner
                            .sink
                            .record(ProxyEvent::Switched {
                                worker: self.worker,
                                run: self.ctx.run,
                                from: label(view.bindings.get(old), old),
                                to: label(view.bindings.get(&next), &next),
                                reason: if exhausted {
                                    "provider reported quota exhaustion".into()
                                } else {
                                    "switch point reached or member unavailable".into()
                                },
                            })
                            .await;
                    }
                    next
                }
                MemberChoice::FallBackToRoute(reason) => {
                    self.report_fallback(reason).await;
                    if let Some(b) = last_429.take() {
                        return b.into_response(&secrets);
                    }
                    // Never drop work: a turn in flight finishes on the
                    // current member while its credential works and the
                    // provider has not refused it; the scheduler moves the
                    // task at the turn's end.
                    let now = self.inner.clock.now();
                    let hard = current.as_ref().is_some_and(|c| {
                        self.inner
                            .hard
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get(c)
                            .is_some_and(|t| *t > now)
                    });
                    match current {
                        Some(c) if view.valid.contains(&c) && !hard => c,
                        _ => return unavailable(),
                    }
                }
            };
            let Some(cred) = view
                .creds
                .get(&member)
                .filter(|_| view.valid.contains(&member))
            else {
                return unavailable();
            };
            let mut rb = self
                .inner
                .client
                .request(parts.method.clone(), &url)
                .body(bytes.clone());
            for (k, v) in &parts.headers {
                if !skip_request_header(k) {
                    rb = rb.header(k, v);
                }
            }
            let (name, mut raw) = match cred.header {
                CredentialHeader::Bearer => (
                    header::AUTHORIZATION,
                    format!("Bearer {}", cred.secret().expose()),
                ),
                CredentialHeader::ApiKey => (
                    HeaderName::from_static("x-api-key"),
                    cred.secret().expose().to_owned(),
                ),
            };
            let value = HeaderValue::from_str(&raw);
            raw.zeroize();
            let Ok(mut value) = value else {
                return unavailable();
            };
            value.set_sensitive(true);
            rb = rb.header(name, value);
            let resp = match rb.send().await {
                Ok(r) => r,
                Err(_) => {
                    tracing::warn!(worker = %self.worker, member = %member, "account proxy upstream unreachable");
                    return upstream_failed();
                }
            };
            let status = resp.status();
            let headers = resp.headers().clone();
            self.observe(&view, &member, &headers, status.as_u16())
                .await;
            tracing::debug!(worker = %self.worker, member = %member, status = status.as_u16(), "account proxy request served");
            if status == StatusCode::TOO_MANY_REQUESTS {
                let body = read_capped(resp).await;
                let typed = typed_quota(&headers, &body, self.inner.clock.now());
                let buffered = Buffered {
                    status,
                    headers,
                    body,
                };
                if typed {
                    self.mark_exhausted(&view, &member, &buffered.headers).await;
                    if !retried {
                        // Nothing reached the worker yet: retry once on the
                        // next member.
                        retried = true;
                        exhausted = true;
                        last_429 = Some(buffered);
                        continue;
                    }
                }
                return buffered.into_response(&secrets);
            }
            if status.is_client_error() || status.is_server_error() {
                let body = read_capped(resp).await;
                return Buffered {
                    status,
                    headers,
                    body,
                }
                .into_response(&secrets);
            }
            // Success: stream through. From here nothing is retried.
            let mut out = Response::new(Body::from_stream(resp.bytes_stream()));
            *out.status_mut() = status;
            *out.headers_mut() = copy_response_headers(&headers);
            return out;
        }
    }
}

/// The pool whose in-session switch a worker may use (spec 7.7 tier 1), or
/// `None` when tier 1 does not apply: a local-only project, a non-native
/// runtime (a loopback listener is unreachable from a container or VM), a
/// harness that is not `Verified`, a profile in no pool, or a pool with
/// `in_session = false`.
pub fn tier1_pool(
    machine: &rookery_core::config::MachineConfig,
    profile: &ProfileName,
    harness: HarnessKind,
    runtime: rookery_core::config::RuntimeKind,
    local_only: bool,
    compat: impl Fn(HarnessKind) -> ProxyCompat,
) -> Option<PoolName> {
    if local_only
        || runtime != rookery_core::config::RuntimeKind::Native
        || compat(harness) != ProxyCompat::Verified
        || !machine.bindings.get(profile)?.provider.is_cloud()
    {
        return None;
    }
    machine
        .account_pools
        .iter()
        .find(|(_, p)| p.in_session && p.members.contains(profile))
        .map(|(name, _)| name.clone())
}
