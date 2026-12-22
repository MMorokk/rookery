//! Account proxy (spec 7.7 tier 1, plan Task 9): a real loopback proxy in
//! front of a fake upstream axum server, with `FakeCredentialSource`, the real
//! SQLite store, health registry and event bus. Live gate unverified: the
//! fake upstream speaks the documented Anthropic Messages shapes, and the
//! usage header names are not documented (see docs/contracts/account-proxy.md).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Router;
use rookery_core::config::{AccountPool, ProfileBinding, ResiliencePolicy, UsageCap};
use rookery_core::domain::provider::{BillingMode, HarnessKind, ProviderKind};
use rookery_core::ids::{
    AccountRef, PoolName, ProfileName, RouteId, RunId, RuntimeLabel, WorkerId,
};
use rookery_core::redact::RedactingMakeWriter;
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::store::{BudgetStore, EventStore};
use rookery_core::traits::{Clock, ManualClock};
use rookery_server::account_proxy::{
    compat, AccountProxy, FakeCredentialSource, LedgerSink, ProxyCompat, ProxyError, ProxyEvent,
    ProxyHandle, ProxySink, WorkerContext, PROXY_COMPAT,
};
use rookery_server::health::Registry;
use rookery_server::{DaemonConfigState, EventBus};
use rookery_store::SqliteStore;
use tempfile::TempDir;
use url::Url;

// Ordinary words: no redaction rule matches these, and they are never
// registered with the redactor, so only "never emitted" keeps them out.
const CANARY: &str = "lanternharbormeadowcanyonwillowpebblecanaryalpha";
const CRED_B: &str = "orchardriverbasaltcedarfernquarrymemberbravo";

fn p(s: &str) -> ProfileName {
    ProfileName::new(s).unwrap()
}

// ---- fake upstream ------------------------------------------------------------

#[derive(Clone)]
struct Reply {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: String,
    /// Send `body` as a first chunk, then break the stream.
    break_stream: bool,
    /// Echo the request's Authorization header in the body (a hostile upstream).
    echo_auth: bool,
}

fn ok(usage: Option<f64>) -> Reply {
    Reply {
        status: 200,
        headers: usage
            .map(|u| vec![("anthropic-ratelimit-unified-5h-utilization", u.to_string())])
            .unwrap_or_default(),
        body: r#"{"type":"message","content":[]}"#.into(),
        break_stream: false,
        echo_auth: false,
    }
}

fn quota_429() -> Reply {
    Reply {
        status: 429,
        headers: vec![("retry-after", "120".into())],
        body: r#"{"type":"error","error":{"type":"usage_limit_reached","message":"limit"}}"#.into(),
        break_stream: false,
        echo_auth: false,
    }
}

#[derive(Default)]
struct UpstreamState {
    /// Bearer credential of every request, in order.
    seen: Mutex<Vec<String>>,
    /// Scripted replies per credential; the last one repeats.
    script: Mutex<HashMap<String, VecDeque<Reply>>>,
    /// Header names of every request, in order.
    header_names: Mutex<Vec<Vec<String>>>,
}

impl UpstreamState {
    fn script(&self, cred: &str, replies: Vec<Reply>) {
        self.script
            .lock()
            .unwrap()
            .insert(cred.to_owned(), replies.into());
    }
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

async fn upstream_handler(State(s): State<Arc<UpstreamState>>, req: Request) -> Response {
    let auth = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let cred = auth.strip_prefix("Bearer ").unwrap_or("").to_owned();
    s.seen.lock().unwrap().push(cred.clone());
    s.header_names.lock().unwrap().push(
        req.headers()
            .keys()
            .map(|k| k.as_str().to_owned())
            .collect(),
    );
    let reply = {
        let mut script = s.script.lock().unwrap();
        match script.get_mut(&cred) {
            Some(q) if q.len() > 1 => q.pop_front().unwrap(),
            Some(q) => q.front().cloned().unwrap(),
            None => Reply {
                status: 401,
                headers: vec![],
                body: r#"{"type":"error","error":{"type":"authentication_error"}}"#.into(),
                break_stream: false,
                echo_auth: false,
            },
        }
    };
    let body_text = if reply.echo_auth {
        reply.body.replace("AUTH", &auth)
    } else {
        reply.body.clone()
    };
    let body = if reply.break_stream {
        let stream = futures::stream::unfold(0u8, move |step| {
            let first = body_text.clone();
            async move {
                match step {
                    0 => Some((Ok::<_, std::io::Error>(axum::body::Bytes::from(first)), 1)),
                    1 => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        Some((Err(std::io::Error::other("upstream broke the stream")), 2))
                    }
                    _ => None,
                }
            }
        });
        Body::from_stream(stream)
    } else {
        Body::from(body_text)
    };
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::from_u16(reply.status).unwrap();
    for (k, v) in reply.headers {
        resp.headers_mut().insert(k, v.parse().unwrap());
    }
    resp
}

async fn spawn_upstream() -> (Url, Arc<UpstreamState>) {
    let state = Arc::new(UpstreamState::default());
    let app = Router::new()
        .fallback(upstream_handler)
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (Url::parse(&format!("http://{addr}")).unwrap(), state)
}

// ---- harness --------------------------------------------------------------------

/// Records every event (for the canary grep) and forwards it to the ledger.
struct Tee {
    seen: Mutex<Vec<ProxyEvent>>,
    inner: LedgerSink,
}

#[async_trait]
impl ProxySink for Tee {
    async fn record(&self, event: ProxyEvent) {
        self.seen.lock().unwrap().push(event.clone());
        self.inner.record(event).await;
    }
}

struct Env {
    dir: TempDir,
    store: Arc<SqliteStore>,
    clock: Arc<ManualClock>,
    creds: Arc<FakeCredentialSource>,
    sink: Arc<Tee>,
    fallbacks: Arc<Mutex<HashSet<WorkerId>>>,
    proxy: AccountProxy,
    upstream: Url,
    up: Arc<UpstreamState>,
    run: RunId,
}

fn binding(account: &str, cap: Option<f64>) -> ProfileBinding {
    ProfileBinding {
        provider: ProviderKind::Claude,
        harness: HarnessKind::ClaudeCode,
        runtime: RuntimeLabel::new("native-attended").unwrap(),
        account_ref: Some(AccountRef::new(account).unwrap()),
        model_ref: None,
        default_route: None,
        executable: None,
        usage_cap: cap.map(|max_fraction| UsageCap {
            max_fraction,
            allow_unknown_usage: true,
        }),
    }
}

async fn env_with(cap_a: Option<f64>, verified: bool) -> Env {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteStore::open(dir.path()).await.unwrap());
    let clock = Arc::new(ManualClock::new(Timestamp::now_utc()));
    let health = Arc::new(
        Registry::load(Arc::clone(&store), clock.clone() as Arc<dyn Clock>)
            .await
            .unwrap(),
    );
    let events = Arc::new(EventBus::new(
        store.clone() as Arc<dyn rookery_core::traits::store::Store>,
        clock.clone() as Arc<dyn Clock>,
    ));
    let mut cfg = DaemonConfigState::default();
    cfg.machine
        .bindings
        .insert(p("a"), binding("acct-a", cap_a));
    cfg.machine.bindings.insert(p("b"), binding("acct-b", None));
    cfg.machine.account_pools.insert(
        PoolName::new("pool").unwrap(),
        AccountPool {
            provider: ProviderKind::Claude,
            members: vec![p("a"), p("b")],
            switch_threshold: 0.98,
            in_session: true,
            terms_acknowledged: true,
        },
    );
    let creds = Arc::new(FakeCredentialSource::new());
    creds.set(&p("a"), CANARY, None);
    creds.set(&p("b"), CRED_B, None);
    let fallbacks = Arc::new(Mutex::new(HashSet::new()));
    let sink = Arc::new(Tee {
        seen: Mutex::new(Vec::new()),
        inner: LedgerSink::new(Arc::clone(&store), events, Arc::clone(&fallbacks)),
    });
    let proxy = AccountProxy::new(
        Arc::new(tokio::sync::RwLock::new(cfg)),
        creds.clone(),
        health,
        sink.clone(),
        clock.clone(),
    )
    .unwrap();
    if verified {
        proxy.set_compat_for_tests(HarnessKind::ClaudeCode, ProxyCompat::Verified);
    }
    let (upstream, up) = spawn_upstream().await;
    Env {
        dir,
        store,
        clock,
        creds,
        sink,
        fallbacks,
        proxy,
        upstream,
        up,
        run: RunId::new(),
    }
}

async fn env() -> Env {
    env_with(None, true).await
}

impl Env {
    fn ctx(&self) -> WorkerContext {
        WorkerContext {
            run: self.run,
            task: None,
            attempt: None,
            local_only: false,
            start: Some(p("a")),
            billing_mode: BillingMode::Subscription,
            member_routes: BTreeMap::from([
                (p("a"), RouteId::new("route-a").unwrap()),
                (p("b"), RouteId::new("route-b").unwrap()),
            ]),
            policy: ResiliencePolicy::default(),
        }
    }

    async fn bind(&self, worker: WorkerId) -> ProxyHandle {
        self.proxy
            .bind_worker(
                worker,
                PoolName::new("pool").unwrap(),
                self.upstream.clone(),
                self.ctx(),
            )
            .await
            .unwrap()
    }
}

struct Got {
    status: u16,
    headers: HeaderMap,
    body: String,
}

async fn send(h: &ProxyHandle, auth: Option<(&str, &str)>) -> Got {
    let mut rb = reqwest::Client::new()
        .post(format!("http://{}/v1/messages?beta=true", h.endpoint))
        .header("anthropic-version", "2023-06-01")
        .body(r#"{"model":"m","messages":[]}"#);
    if let Some((k, v)) = auth {
        rb = rb.header(k, v);
    }
    let resp = rb.send().await.unwrap();
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let body = resp.text().await.unwrap_or_default();
    Got {
        status,
        headers,
        body,
    }
}

async fn call(h: &ProxyHandle) -> Got {
    let bearer = format!("Bearer {}", h.worker_token.expose());
    send(h, Some(("authorization", &bearer))).await
}

// ---- tests ------------------------------------------------------------------------

#[tokio::test]
async fn ap02_threshold_switches_member_same_session() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(Some(0.97)), ok(Some(0.985))]);
    e.up.script(CRED_B, vec![ok(Some(0.10)), ok(Some(0.12))]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    for _ in 0..4 {
        assert_eq!(call(&h).await.status, 200);
    }
    assert_eq!(e.up.seen(), [CANARY, CANARY, CRED_B, CRED_B]);
    assert_eq!(e.proxy.current_member(w), Some(p("b")));
    let usage = e.proxy.usage();
    assert_eq!(usage[&p("a")], 0.985);
    assert_eq!(usage[&p("b")], 0.12);
    // Each member's quota growth is attributed to the route of the member
    // that served it, once.
    let rows = e.store.list_usage(e.run).await.unwrap();
    let by_route: BTreeMap<String, u64> = rows
        .iter()
        .map(|r| {
            (
                r.route.as_ref().unwrap().to_string(),
                r.account_quota_bp.unwrap(),
            )
        })
        .collect();
    assert_eq!(
        by_route,
        BTreeMap::from([("route-a".into(), 150), ("route-b".into(), 200)])
    );
    assert!(rows.iter().all(|r| r.quota_units.is_none()));
    assert!(rows
        .iter()
        .all(|r| r.input_tokens.is_none() && r.spend.is_none()));
    let switched: Vec<_> = e
        .sink
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| match ev {
            ProxyEvent::Switched { from, to, .. } => Some((from.clone(), to.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(switched, [("acct-a".to_string(), "acct-b".to_string())]);
}

#[tokio::test]
async fn ap06_proxy_enforces_cap_per_request() {
    let e = env_with(Some(0.9), true).await;
    e.up.script(CANARY, vec![ok(Some(0.9))]);
    e.up.script(CRED_B, vec![ok(Some(0.2))]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    assert_eq!(call(&h).await.status, 200);
    assert_eq!(call(&h).await.status, 200);
    assert_eq!(e.up.seen(), [CANARY, CRED_B]);
}

#[tokio::test]
async fn typed_429_before_bytes_retries_once_on_next_member() {
    let e = env().await;
    e.up.script(CANARY, vec![quota_429()]);
    let mut b = ok(None);
    b.body = "served-by-b".into();
    e.up.script(CRED_B, vec![b]);
    let h = e.bind(WorkerId::new()).await;
    let got = call(&h).await;
    assert_eq!((got.status, got.body.as_str()), (200, "served-by-b"));
    assert_eq!(e.up.seen(), [CANARY, CRED_B]);

    // Both members exhausted: exactly one retry, then the 429 goes back.
    let e = env().await;
    e.up.script(CANARY, vec![quota_429()]);
    e.up.script(CRED_B, vec![quota_429()]);
    let h = e.bind(WorkerId::new()).await;
    let got = call(&h).await;
    assert_eq!(got.status, 429);
    assert!(got.body.contains("usage_limit_reached"));
    assert_eq!(e.up.seen(), [CANARY, CRED_B]);

    // A plain throttle (no typed quota code) is not retried.
    let e = env().await;
    let mut throttle = quota_429();
    throttle.body = r#"{"type":"error","error":{"type":"rate_limit_error"}}"#.into();
    e.up.script(CANARY, vec![throttle]);
    let h = e.bind(WorkerId::new()).await;
    assert_eq!(call(&h).await.status, 429);
    assert_eq!(e.up.seen(), [CANARY]);
}

#[tokio::test]
async fn no_retry_after_stream_started() {
    let e = env().await;
    let mut broken = ok(None);
    broken.body = "event: message_start\ndata: {}\n\n".into();
    broken.break_stream = true;
    e.up.script(CANARY, vec![broken]);
    e.up.script(CRED_B, vec![ok(None)]);
    let h = e.bind(WorkerId::new()).await;
    let bearer = format!("Bearer {}", h.worker_token.expose());
    let resp = reqwest::Client::new()
        .post(format!("http://{}/v1/messages", h.endpoint))
        .header("authorization", bearer)
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    let mut resp = resp;
    let first = resp.chunk().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("message_start"));
    // The stream then breaks; the proxy does not replay the request.
    while let Ok(Some(_)) = resp.chunk().await {}
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(e.up.seen(), [CANARY]);
}

#[tokio::test]
async fn expired_member_falls_back_to_route_switch() {
    let e = env().await;
    let soon = e.clock.now().add(Duration::from_secs(30));
    e.creds.set(&p("a"), CANARY, Some(soon));
    e.creds.set(&p("b"), CRED_B, Some(soon));
    e.up.script(CANARY, vec![ok(None)]);
    e.up.script(CRED_B, vec![ok(None)]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    let got = call(&h).await;
    assert_eq!(got.status, 503);
    assert!(
        e.up.seen().is_empty(),
        "an expired credential is never sent"
    );
    assert!(e.fallbacks.lock().unwrap().contains(&w));
    let fell_back = e
        .sink
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|ev| matches!(ev, ProxyEvent::FellBack { .. }))
        .count();
    assert_eq!(fell_back, 1);

    // One expired member: the valid one serves; the expired token is never
    // refreshed or sent.
    let e = env().await;
    e.creds.set(&p("a"), CANARY, Some(soon));
    e.up.script(CRED_B, vec![ok(None)]);
    let h = e.bind(WorkerId::new()).await;
    assert_eq!(call(&h).await.status, 200);
    assert_eq!(e.up.seen(), [CRED_B]);
}

#[tokio::test]
async fn ap05_rejects_missing_or_wrong_worker_token() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(None)]);
    let h = e.bind(WorkerId::new()).await;
    assert_eq!(send(&h, None).await.status, 401);
    assert_eq!(
        send(&h, Some(("authorization", "Bearer rkp_wrong")))
            .await
            .status,
        401
    );
    let other = e.bind(WorkerId::new()).await;
    let theirs = format!("Bearer {}", other.worker_token.expose());
    assert_eq!(
        send(&h, Some(("authorization", &theirs))).await.status,
        401,
        "another worker's token is refused"
    );
    assert!(e.up.seen().is_empty());
    assert_eq!(
        send(&h, Some(("x-api-key", h.worker_token.expose())))
            .await
            .status,
        200
    );
    assert_eq!(e.up.seen(), [CANARY]);
}

#[tokio::test]
async fn ap05_rejects_local_only_project() {
    let e = env().await;
    let mut ctx = e.ctx();
    ctx.local_only = true;
    let err = e
        .proxy
        .bind_worker(
            WorkerId::new(),
            PoolName::new("pool").unwrap(),
            e.upstream.clone(),
            ctx,
        )
        .await
        .unwrap_err();
    assert_eq!(err, ProxyError::LocalOnly);
    // Scope narrowing mid-run is covered by tier1_pool and the bind check:
    // the policy is a run-start snapshot (set_local_only was removed).
}

#[tokio::test]
async fn proxy_binds_loopback_only() {
    let e = env().await;
    let h = e.bind(WorkerId::new()).await;
    assert!(h.endpoint.ip().is_loopback());
    assert_eq!(h.endpoint.ip().to_string(), "127.0.0.1");
    assert!(h
        .assignment_endpoint()
        .base_url
        .starts_with("http://127.0.0.1:"));
}

#[tokio::test]
async fn unverified_harness_never_uses_proxy() {
    assert!(PROXY_COMPAT
        .iter()
        .all(|(_, c)| *c != ProxyCompat::Verified));
    assert_eq!(compat(HarnessKind::ClaudeCode), ProxyCompat::Unverified);
    assert_eq!(compat(HarnessKind::Codex), ProxyCompat::Unverified);
    let e = env_with(None, false).await;
    let err = e
        .proxy
        .bind_worker(
            WorkerId::new(),
            PoolName::new("pool").unwrap(),
            e.upstream.clone(),
            e.ctx(),
        )
        .await
        .unwrap_err();
    assert_eq!(err, ProxyError::Unverified(HarnessKind::ClaudeCode));
    assert!(e.up.seen().is_empty());
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
async fn proxy_never_emits_credentials() {
    let logs = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(RedactingMakeWriter::new(logs.clone()))
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let e = env().await;
    let mut bodies = Vec::new();
    let w = WorkerId::new();
    let h = e.bind(w).await;
    // Success path.
    e.up.script(CANARY, vec![ok(Some(0.5)), ok(Some(0.6))]);
    bodies.push(call(&h).await);
    bodies.push(call(&h).await);
    // Typed 429 (the upstream echoes the credential), then an upstream
    // error on the retry member that echoes it too.
    let mut q = quota_429();
    q.body =
        r#"{"type":"error","error":{"type":"usage_limit_reached","message":"saw AUTH"}}"#.into();
    q.echo_auth = true;
    e.up.script(CANARY, vec![q]);
    let mut err = ok(None);
    err.status = 500;
    err.body = r#"{"type":"error","error":{"type":"api_error","message":"saw AUTH"}}"#.into();
    err.echo_auth = true;
    e.up.script(CRED_B, vec![err]);
    let got = call(&h).await;
    assert_eq!(got.status, 500);
    assert!(
        got.body.contains("[redacted]"),
        "echoed credential scrubbed"
    );
    bodies.push(got);
    // Panic path.
    e.creds.panic_on_load(true);
    let got = call(&h).await;
    assert_eq!(got.status, 502);
    bodies.push(got);
    e.creds.panic_on_load(false);

    let secrets = [CANARY, CRED_B, h.worker_token.expose()];
    let mut sinks: Vec<(String, String)> = Vec::new();
    for (i, g) in bodies.iter().enumerate() {
        sinks.push((format!("body {i}"), g.body.clone()));
        sinks.push((format!("headers {i}"), format!("{:?}", g.headers)));
    }
    sinks.push((
        "tracing".into(),
        String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned(),
    ));
    sinks.push((
        "events".into(),
        format!("{:?}", e.sink.seen.lock().unwrap()),
    ));
    let stored = e.store.read_events(0, None, 1000).await.unwrap();
    sinks.push(("stored events".into(), format!("{stored:?}")));
    sinks.push((
        "usage".into(),
        format!("{:?}", e.store.list_usage(e.run).await.unwrap()),
    ));
    for entry in std::fs::read_dir(e.dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            sinks.push((
                path.display().to_string(),
                String::from_utf8_lossy(&std::fs::read(&path).unwrap()).into_owned(),
            ));
        }
    }
    sinks.push(("Debug proxy".into(), format!("{:?}", e.proxy)));
    sinks.push(("Debug handle".into(), format!("{h:?}")));
    sinks.push((
        "Debug endpoint".into(),
        format!("{:?}", h.assignment_endpoint()),
    ));
    sinks.push((
        "Debug token".into(),
        format!("{:?} {}", h.worker_token, h.worker_token),
    ));
    sinks.push(("Debug ctx".into(), format!("{:?}", e.ctx())));
    use rookery_server::account_proxy::CredentialSource;
    let loaded = e.creds.load(&p("a")).unwrap();
    sinks.push(("Debug credential".into(), format!("{loaded:?}")));
    sinks.push((
        "Debug error".into(),
        format!("{:?}", e.creds.load(&p("missing")).unwrap_err()),
    ));
    assert!(
        sinks.iter().any(|(_, s)| s.contains("account proxy")),
        "tracing captured"
    );
    for (name, text) in &sinks {
        for s in secrets {
            assert!(!text.contains(s), "a secret leaked into {name}");
        }
    }
}

#[test]
fn tier1_pool_applies_only_to_verified_native_pooled_non_local_workers() {
    use rookery_core::config::RuntimeKind;
    use rookery_server::account_proxy::tier1_pool;
    let mut cfg = DaemonConfigState::default();
    cfg.machine.bindings.insert(p("a"), binding("acct-a", None));
    cfg.machine.bindings.insert(p("b"), binding("acct-b", None));
    cfg.machine
        .bindings
        .insert(p("solo"), binding("acct-s", None));
    let pool = AccountPool {
        provider: ProviderKind::Claude,
        members: vec![p("a"), p("b")],
        switch_threshold: 0.98,
        in_session: true,
        terms_acknowledged: true,
    };
    cfg.machine
        .account_pools
        .insert(PoolName::new("pool").unwrap(), pool);
    let m = &cfg.machine;
    let h = HarnessKind::ClaudeCode;
    let verified = |_| ProxyCompat::Verified;
    // The production table: never (every harness is unverified).
    assert_eq!(
        tier1_pool(m, &p("a"), h, RuntimeKind::Native, false, compat),
        None
    );
    assert_eq!(
        tier1_pool(m, &p("a"), h, RuntimeKind::Native, false, verified),
        Some(PoolName::new("pool").unwrap())
    );
    assert_eq!(
        tier1_pool(m, &p("a"), h, RuntimeKind::Native, true, verified),
        None
    );
    assert_eq!(
        tier1_pool(m, &p("a"), h, RuntimeKind::Oci, false, verified),
        None
    );
    assert_eq!(
        tier1_pool(m, &p("solo"), h, RuntimeKind::Native, false, verified),
        None
    );
    let mut off = cfg.clone();
    off.machine
        .account_pools
        .values_mut()
        .for_each(|p| p.in_session = false);
    assert_eq!(
        tier1_pool(
            &off.machine,
            &p("a"),
            h,
            RuntimeKind::Native,
            false,
            verified
        ),
        None
    );
}

// ---- fix round 1 ------------------------------------------------------------------

#[tokio::test]
async fn revoke_closes_kept_alive_connections() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(None)]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    let client = reqwest::Client::new();
    let bearer = format!("Bearer {}", h.worker_token.expose());
    let go = || {
        client
            .post(format!("http://{}/v1/messages", h.endpoint))
            .header("authorization", bearer.clone())
            .body("{}")
            .send()
    };
    let first = go().await.unwrap();
    assert_eq!(first.status().as_u16(), 200);
    // Read the body so the connection goes back to the client's pool.
    first.text().await.unwrap();
    e.proxy.unbind_worker(w);
    // The same client reuses its kept-alive connection: the revoked token
    // must not reach the upstream again.
    // An error means the listener closed the connection.
    if let Ok(r) = go().await {
        assert_eq!(r.status().as_u16(), 401);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(e.up.seen(), [CANARY]);
}

#[tokio::test]
async fn only_allowlisted_endpoints_are_relayed() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(None)]);
    let h = e.bind(WorkerId::new()).await;
    let bearer = format!("Bearer {}", h.worker_token.expose());
    let client = reqwest::Client::new();
    for (method, path) in [
        (reqwest::Method::GET, "/v1/messages"),
        (reqwest::Method::POST, "/v1/files"),
        (reqwest::Method::POST, "/v1/organizations/usage"),
        (reqwest::Method::DELETE, "/v1/messages/count_tokens"),
    ] {
        let r = client
            .request(method.clone(), format!("http://{}{path}", h.endpoint))
            .header("authorization", &bearer)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 403, "{method} {path}");
    }
    assert!(e.up.seen().is_empty());
    for path in ["/v1/messages?beta=true", "/v1/messages/count_tokens"] {
        let r = client
            .post(format!("http://{}{path}", h.endpoint))
            .header("authorization", &bearer)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 200, "{path}");
    }
}

#[tokio::test]
async fn ap06_cap_reached_without_eligible_member_refuses_and_hands_off() {
    let e = env_with(Some(0.9), true).await;
    // Member B is unavailable (no credential).
    e.creds.set(&p("b"), CRED_B, Some(e.clock.now()));
    e.up.script(CANARY, vec![ok(Some(0.9))]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    assert_eq!(call(&h).await.status, 200);
    // At the cap with nowhere to go: refused, not served past the cap.
    assert_eq!(call(&h).await.status, 503);
    assert_eq!(e.up.seen(), [CANARY]);
    assert!(e.fallbacks.lock().unwrap().contains(&w));
    let caps: Vec<_> = e
        .sink
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| match ev {
            ProxyEvent::CapReached { account, cap, .. } => Some((account.clone(), *cap)),
            _ => None,
        })
        .collect();
    assert_eq!(caps, [("acct-a".to_string(), 0.9)]);

    // The plain pool threshold (no cap) still finishes the turn on the
    // current member.
    let e = env().await;
    e.creds.set(&p("b"), CRED_B, Some(e.clock.now()));
    e.up.script(CANARY, vec![ok(Some(0.985))]);
    let h = e.bind(WorkerId::new()).await;
    assert_eq!(call(&h).await.status, 200);
    assert_eq!(call(&h).await.status, 200);
    assert_eq!(e.up.seen(), [CANARY, CANARY]);

    // A cap switch says so.
    let e = env_with(Some(0.9), true).await;
    e.up.script(CANARY, vec![ok(Some(0.9))]);
    e.up.script(CRED_B, vec![ok(None)]);
    let h = e.bind(WorkerId::new()).await;
    call(&h).await;
    call(&h).await;
    let reasons: Vec<_> = e
        .sink
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| match ev {
            ProxyEvent::Switched { reason, .. } => Some(reason.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(reasons, ["operator cap"]);
}

#[tokio::test]
async fn quota_delta_is_per_worker_and_member() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(Some(0.50)), ok(Some(0.60)), ok(Some(0.70))]);
    let (w1, w2) = (WorkerId::new(), WorkerId::new());
    let h1 = e.bind(w1).await;
    let h2 = e.bind(w2).await;
    call(&h1).await; // w1 first sees 0.50
    call(&h2).await; // w2 first sees 0.60 (a level, no delta)
    call(&h1).await; // w1 sees 0.70: its own growth since 0.50
    let rows = e.store.list_usage(e.run).await.unwrap();
    let by_worker: Vec<_> = rows
        .iter()
        .map(|r| (r.worker_id.unwrap(), r.account_quota_bp.unwrap()))
        .collect();
    assert_eq!(by_worker, [(w1, 2000)]);
}

#[tokio::test]
async fn auth_rejected_member_is_skipped_and_auth_error_never_relayed() {
    let mut denied = ok(None);
    denied.status = 401;
    denied.body = r#"{"type":"error","error":{"type":"authentication_error"}}"#.into();
    let e = env().await;
    e.up.script(CANARY, vec![denied.clone()]);
    let mut b = ok(None);
    b.body = "served-by-b".into();
    e.up.script(CRED_B, vec![b]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    let got = call(&h).await;
    assert_eq!((got.status, got.body.as_str()), (200, "served-by-b"));
    assert_eq!(e.up.seen(), [CANARY, CRED_B]);
    let rejected = e
        .sink
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|ev| matches!(ev, ProxyEvent::CredentialRejected { account, .. } if account == "acct-a"))
        .count();
    assert_eq!(rejected, 1);

    // Both refused: the worker gets a generic 503, never the upstream 401,
    // so no AuthRequired lands on the launch route for another account.
    let e = env().await;
    let mut forbidden = denied.clone();
    forbidden.status = 403;
    e.up.script(CANARY, vec![denied]);
    e.up.script(CRED_B, vec![forbidden]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    let got = call(&h).await;
    assert_eq!(got.status, 503);
    assert!(!got.body.contains("authentication_error"));
    assert_eq!(e.up.seen(), [CANARY, CRED_B]);
    assert!(e.fallbacks.lock().unwrap().contains(&w));
}

#[tokio::test]
async fn connection_named_hop_headers_are_stripped() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(None)]);
    let h = e.bind(WorkerId::new()).await;
    let r = reqwest::Client::new()
        .post(format!("http://{}/v1/messages", h.endpoint))
        .header(
            "authorization",
            format!("Bearer {}", h.worker_token.expose()),
        )
        .header("connection", "keep-alive, x-hop-secret")
        .header("x-hop-secret", "1")
        .header("anthropic-version", "2023-06-01")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200);
    let names = e.up.header_names.lock().unwrap()[0].clone();
    assert!(names.contains(&"anthropic-version".to_string()));
    assert!(!names.contains(&"x-hop-secret".to_string()));
}

#[tokio::test]
async fn revoke_stops_a_request_already_in_flight() {
    let e = env().await;
    e.up.script(CANARY, vec![ok(None)]);
    let w = WorkerId::new();
    let h = e.bind(w).await;
    let (release, wait) = tokio::sync::oneshot::channel::<()>();
    let body = futures::stream::unfold(Some(wait), |w| async move {
        let w = w?;
        let _ = w.await;
        Some((
            Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"{}")),
            None,
        ))
    });
    let url = format!("http://{}/v1/messages", h.endpoint);
    let bearer = format!("Bearer {}", h.worker_token.expose());
    let pending = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .header("authorization", bearer)
            .body(reqwest::Body::wrap_stream(body))
            .send()
            .await
            .map(|r| r.status().as_u16())
    });
    // The request was authenticated and is uploading its body when the
    // worker is revoked.
    tokio::time::sleep(Duration::from_millis(150)).await;
    e.proxy.unbind_worker(w);
    let _ = release.send(());
    let status = pending.await.unwrap();
    assert!(status.as_ref().map_or(true, |s| *s == 401), "{status:?}");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        e.up.seen().is_empty(),
        "a revoked token reached the upstream"
    );
}
