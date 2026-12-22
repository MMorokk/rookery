//! Integration tests covering daemon lock, operator API auth/CSRF/bootstrap,
//! embedded dashboard serving contract, operator CRUD/SSE/plans/scopes,
//! narrowly scoped worker API, and the `rmcp` MCP server (direct, HTTP, and
//! Unix socket transports).

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use axum::{
    body::Body,
    http::{header, Method, Request, StatusCode},
};
use rookery_core::{
    api::{
        operator::{
            AddProfileRequest, AnswerQuestionRequest, ApprovePlanRequest, ApproveScopeRequest,
            BootstrapCodeResponse, BootstrapRequest, CreatePlanRequest, CreateScopeRequest,
            DaemonStatus, PlanView, ProfileList, RenameProfileRequest, ScopeView,
            SimulateRoutingRequest, SimulateRoutingResponse, BOOTSTRAP_CODE_TTL_SECS,
        },
        worker::{
            AckMessageResponse, CheckMessagesResponse, PeerList, SendMessageRequest,
            SendMessageResponse, SubmitPlanRequest, SubmitPlanReviewRequest,
        },
        ApiError, ErrorCode,
    },
    config::{
        MachineConfig, PlanReviewConfig, ProfileBinding, ProjectPolicy, RoleRouting, RoleSpec,
        RouteConfig, RoutingStrategy, RuntimeConfig, RuntimeKind, TeamPreset, TeamRouting,
        WorkspaceManifest, SCHEMA_VERSION,
    },
    domain::{
        catalog::MeasuredQuality,
        event::EventKind,
        message::MessageState,
        plan::{PlanContent, PlanReviewMode, PlanState, PlanTask},
        profile::VerificationStatus,
        provider::{
            Actor, BillingMode, ComplexityBand, DataPolicy, HarnessKind, ModelCapability,
            ProviderKind, QualityTier, RiskLevel,
        },
        review::{FindingSeverity, ReviewVerdict},
        run::{Run, RunMode, RunState},
        security::{ScopeDocument, ScopeState},
        worker::{RoleKind, Worker, WorkerState},
    },
    ids::{
        AccountRef, IdempotencyKey, ProfileName, ProjectId, RevisionNumber, RoleName, RouteId,
        RunId, RuntimeLabel, TaskKey, TeamName, WorkerId,
    },
    redact::redact,
    routing::{binding_digest, Status as RouteStatus},
    timestamp::Timestamp,
    traits::{
        store::{PlanStore, RunStore, WorkerStore},
        Clock, ManualClock,
    },
};
use rookery_server::{
    dashboard::DASHBOARD_CSP, DaemonOptions, DaemonState, RookeryMcpServer, WorkerBroker,
    WorkerScope,
};
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

fn test_configs() -> (MachineConfig, WorkspaceManifest) {
    let project = ProjectId::new("demo").unwrap();
    let team = TeamName::new("adaptive").unwrap();
    let runtime_lbl = RuntimeLabel::new("native-attended").unwrap();
    let claude_prof = ProfileName::new("claude-lab").unwrap();
    let codex_prof = ProfileName::new("codex-lab").unwrap();
    let cheap_route = RouteId::new("codex-economy").unwrap();
    let strong_route = RouteId::new("claude-strong").unwrap();

    let mut runtimes = BTreeMap::new();
    runtimes.insert(
        runtime_lbl.clone(),
        RuntimeConfig {
            kind: RuntimeKind::Native,
            attended: true,
            image: None,
            engine: None,
            launcher: None,
            env_allowlist: Vec::new(),
        },
    );

    let mut bindings = BTreeMap::new();
    bindings.insert(
        claude_prof.clone(),
        ProfileBinding {
            provider: ProviderKind::Claude,
            harness: HarnessKind::ClaudeCode,
            runtime: runtime_lbl.clone(),
            account_ref: Some(AccountRef::new("claude-acct-1").unwrap()),
            model_ref: None,
            default_route: Some(strong_route.clone()),
            executable: None,
            usage_cap: None,
        },
    );
    bindings.insert(
        codex_prof.clone(),
        ProfileBinding {
            provider: ProviderKind::Codex,
            harness: HarnessKind::Codex,
            runtime: runtime_lbl,
            account_ref: Some(AccountRef::new("codex-acct-1").unwrap()),
            model_ref: None,
            default_route: Some(cheap_route.clone()),
            executable: None,
            usage_cap: None,
        },
    );

    let mut model_routes = BTreeMap::new();
    model_routes.insert(
        cheap_route.clone(),
        RouteConfig {
            profile: codex_prof.clone(),
            model_id: Some("gpt-5-mini".into()),
            model_ref: None,
            tier: QualityTier::Economy,
            billing_mode: BillingMode::Subscription,
            relative_cost: Some(10),
            verified: false,
            capabilities: BTreeSet::from([
                ModelCapability::Read,
                ModelCapability::Edit,
                ModelCapability::Review,
                ModelCapability::Message,
            ]),
            context_limit: Some(64_000),
            api_price: None,
            task_family_tiers: BTreeMap::new(),
            allowed_projects: Vec::new(),
        },
    );
    model_routes.insert(
        strong_route.clone(),
        RouteConfig {
            profile: claude_prof.clone(),
            model_id: Some("claude-opus".into()),
            model_ref: None,
            tier: QualityTier::Premium,
            billing_mode: BillingMode::Subscription,
            relative_cost: Some(80),
            verified: false,
            capabilities: BTreeSet::from([
                ModelCapability::Read,
                ModelCapability::Edit,
                ModelCapability::Review,
                ModelCapability::Coordinate,
                ModelCapability::Message,
            ]),
            context_limit: Some(200_000),
            api_price: None,
            task_family_tiers: BTreeMap::new(),
            allowed_projects: Vec::new(),
        },
    );

    let policy = ProjectPolicy {
        allowed_profiles: vec![claude_prof.clone(), codex_prof.clone()],
        allowed_routes: vec![cheap_route.clone(), strong_route.clone()],
        max_agents: 4,
        max_minutes: 30,
        max_code_review_rounds: 2,
        max_plan_review_rounds: 2,
        max_plan_review_seconds: 300,
        plan_approval: Default::default(),
        max_restarts_per_worker: 1,
        allowed_billing_modes: vec![BillingMode::Subscription, BillingMode::Local],
        max_estimated_api_usd_micros: 0,
        allow_auto_model_escalation: false,
        data_policy: DataPolicy::Hybrid,
        allow_push: false,
        allow_deploy: false,
        allow_cybersecurity: true,
        repository: None,
        resilience: None,
    };

    let mut machine_projects = BTreeMap::new();
    machine_projects.insert(project.clone(), policy.clone());
    let mut manifest_projects = BTreeMap::new();
    manifest_projects.insert(project, policy);

    let mut roles = BTreeMap::new();
    roles.insert(
        RoleName::new("lead").unwrap(),
        RoleSpec {
            role: RoleKind::Coordinator,
            profile: Some(claude_prof),
            routing: RoleRouting::Fixed,
            route: Some(strong_route.clone()),
            candidate_routes: Vec::new(),
        },
    );
    roles.insert(
        RoleName::new("developer").unwrap(),
        RoleSpec {
            role: RoleKind::Developer,
            profile: None,
            routing: RoleRouting::Auto,
            route: None,
            candidate_routes: vec![cheap_route.clone(), strong_route.clone()],
        },
    );

    let mut teams = BTreeMap::new();
    teams.insert(
        team,
        TeamPreset {
            description: Some("adaptive test team".into()),
            roles,
            routing: Some(TeamRouting {
                strategy: RoutingStrategy::CostFirst,
                allowed_routes: vec![cheap_route.clone(), strong_route.clone()],
                max_escalations_per_task: 1,
                classifier: Default::default(),
                min_tier_simple: QualityTier::Economy,
                min_tier_moderate: QualityTier::Standard,
                min_tier_complex: QualityTier::Premium,
                min_tier_critical: QualityTier::Premium,
            }),
            plan_review: Some(PlanReviewConfig {
                mode: PlanReviewMode::On,
                auto_min_complexity: ComplexityBand::Complex,
                auto_on_ambiguous_goal: true,
                max_rounds: 2,
                max_wall_seconds: 300,
                candidate_routes: vec![cheap_route],
                prefer_distinct_provider: true,
                allow_same_model: false,
            }),
            security: None,
            efficiency: None,
        },
    );

    let machine = MachineConfig {
        schema_version: SCHEMA_VERSION,
        daemon: Default::default(),
        bindings,
        runtimes,
        local_models: BTreeMap::new(),
        model_routes,
        projects: machine_projects,
        account_pools: BTreeMap::new(),
    };
    let manifest = WorkspaceManifest {
        schema_version: SCHEMA_VERSION,
        projects: manifest_projects,
        teams,
    };
    (machine, manifest)
}

async fn make_daemon(dir: &TempDir, clock: Option<Arc<ManualClock>>) -> DaemonState {
    let (machine, manifest) = test_configs();
    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    if let Some(c) = clock {
        opts.clock = Some(c);
    }
    DaemonState::open(opts).await.expect("open daemon")
}

async fn read_body_bytes(resp: axum::response::Response) -> Vec<u8> {
    use axum::body::to_bytes;
    to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .expect("read body")
        .to_vec()
}

#[tokio::test]
async fn daemon_lock_excludes_second_instance() {
    let dir = TempDir::new().unwrap();
    let _first = make_daemon(&dir, None).await;

    let (machine, manifest) = test_configs();
    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let err = DaemonState::open(opts)
        .await
        .err()
        .expect("second daemon must fail on daemon.lock");
    assert_eq!(err.code, ErrorCode::Conflict);
}

#[tokio::test]
async fn operator_auth_host_origin_and_bootstrap_flow() {
    let dir = TempDir::new().unwrap();
    let clock = Arc::new(ManualClock::new(
        Timestamp::from_unix_millis(1_700_000_000_000).unwrap(),
    ));
    let state = make_daemon(&dir, Some(Arc::clone(&clock))).await;

    // 1. Non-loopback bind is strictly rejected.
    let non_loopback: SocketAddr = "0.0.0.0:0".parse().unwrap();
    let bind_err = state
        .clone()
        .serve(non_loopback)
        .await
        .expect_err("non-loopback bind must be rejected");
    assert_eq!(bind_err.kind(), std::io::ErrorKind::PermissionDenied);

    // 2. Operator token file exists with 0600 permissions and is redacted.
    let token_path = state.token_path();
    let token = std::fs::read_to_string(token_path).unwrap();
    assert!(token.starts_with("rk_"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(token_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    assert!(!redact(&format!("leaked {token} here")).contains(&token));

    let app = state.operator_router();

    // 3. Missing auth -> 401 ApiError.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/daemon/status")
                .header(header::HOST, "127.0.0.1:9999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 4. Token in URL query string -> 400 bad_request.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/daemon/status?token={token}"))
                .header(header::HOST, "127.0.0.1:9999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 5. Non-loopback Host header (DNS rebinding) -> 403 forbidden.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/daemon/status")
                .header(header::HOST, "attacker.example:9999")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // 6. Cross-origin POST -> 403 forbidden.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/bootstrap-code")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::ORIGIN, "http://evil.example")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // 7. Mint one-time bootstrap code with Bearer token -> 200 OK, TTL <= 60s.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/bootstrap-code")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let code_resp: BootstrapCodeResponse =
        serde_json::from_slice(&read_body_bytes(resp).await).unwrap();
    assert!(
        code_resp.expires_at.since(clock.now()) <= Duration::from_secs(BOOTSTRAP_CODE_TTL_SECS)
    );
    assert!(!redact(&code_resp.code).contains(&code_resp.code));

    // 8. Exchange bootstrap code -> Set-Cookie HttpOnly; SameSite=Strict.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/bootstrap")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::ORIGIN, "http://127.0.0.1:9999")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&BootstrapRequest {
                        code: code_resp.code.clone(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let set_cookie = resp
        .headers()
        .get(header::SET_COOKIE)
        .expect("Set-Cookie header")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    let cookie_pair = set_cookie.split(';').next().unwrap().to_owned();

    // 9. Replaying the single-use code fails with 401.
    let replay = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/bootstrap")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&BootstrapRequest {
                        code: code_resp.code,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::UNAUTHORIZED);

    // 10. Session cookie works on GET /v1/daemon/status...
    let status_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/daemon/status")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status: DaemonStatus = serde_json::from_slice(&read_body_bytes(status_resp).await).unwrap();
    assert_eq!(status.api_version, "v1");

    // 11. ...but session cookie is REJECTED on POST /v1/auth/bootstrap-code!
    let cookie_mint = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/bootstrap-code")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_mint.status(), StatusCode::UNAUTHORIZED);

    // 12. Expired bootstrap code is rejected.
    let exp_code = state.auth.mint_bootstrap_code().await;
    clock.advance(Duration::from_secs(BOOTSTRAP_CODE_TTL_SECS + 1));
    let expired = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/bootstrap")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&BootstrapRequest {
                        code: exp_code.code,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expired.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn dashboard_embedding_contract_and_api_404_isolation() {
    let dir = TempDir::new().unwrap();
    let state = make_daemon(&dir, None).await;
    let token = state.auth.operator_token().to_owned();
    let app = state.operator_router();

    // Without `embed-dashboard`, GET / returns 503 with guidance + mandatory security headers.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::HOST, "127.0.0.1:9999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    #[cfg(not(feature = "embed-dashboard"))]
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    #[cfg(feature = "embed-dashboard")]
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_SECURITY_POLICY).unwrap(),
        DASHBOARD_CSP
    );
    assert_eq!(
        resp.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
        "nosniff"
    );
    assert_eq!(resp.headers().get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
    assert_eq!(
        resp.headers().get(header::REFERRER_POLICY).unwrap(),
        "no-referrer"
    );
    assert!(resp
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .is_none());
    let text = String::from_utf8(read_body_bytes(resp).await).unwrap();
    #[cfg(not(feature = "embed-dashboard"))]
    assert_eq!(text, rookery_server::dashboard::NOT_EMBEDDED_MESSAGE);
    #[cfg(feature = "embed-dashboard")]
    assert!(text.contains("id=\"root\""));

    // Unknown /v1/* path must return structured JSON 404 (never dashboard HTML/503).
    let api_404 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/does-not-exist")
                .header(header::HOST, "127.0.0.1:9999")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(api_404.status(), StatusCode::NOT_FOUND);
    let err: ApiError = serde_json::from_slice(&read_body_bytes(api_404).await).unwrap();
    assert_eq!(err.code, ErrorCode::NotFound);
}

#[tokio::test]
async fn operator_api_profiles_scopes_routing_plans_and_sse_resume() {
    let dir = TempDir::new().unwrap();
    let clock = Arc::new(ManualClock::new(
        Timestamp::from_unix_millis(1_700_000_000_000).unwrap(),
    ));
    let state = make_daemon(&dir, Some(Arc::clone(&clock))).await;
    let token = state.auth.operator_token().to_owned();
    let auth_hdr = format!("Bearer {token}");

    // Seed verified probe statuses for simulation.
    let now = clock.now();
    {
        let machine = state.config.read().await.machine.clone();
        for route_name in ["codex-economy", "claude-strong"] {
            let rid = RouteId::new(route_name).unwrap();
            let digest = binding_digest(&machine, &rid).unwrap();
            state
                .set_route_status(
                    rid,
                    RouteStatus {
                        binding: digest,
                        verification: VerificationStatus::Verified {
                            at: now,
                            evidence: "synthetic probe".into(),
                        },
                        ready: true,
                        quality: MeasuredQuality {
                            samples: 5,
                            success_permille: 950,
                            tool_reliability_permille: 950,
                            last_validated: now,
                        },
                        latency_ms: Some(150),
                        pressure_permille: 0,
                        quota: None,
                    },
                )
                .await;
        }
    }

    let app = state.operator_router();

    // ---- Profiles CRUD ----
    let add_req = AddProfileRequest {
        name: ProfileName::new("google-lab").unwrap(),
        provider: ProviderKind::Google,
        harness: Some(HarnessKind::Antigravity),
        runtime: Some(RuntimeLabel::new("native-attended").unwrap()),
        account_ref: Some(AccountRef::new("google-acct").unwrap()),
        model_ref: None,
    };
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/profiles")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&add_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let rename_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/profiles/google-lab/rename")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&RenameProfileRequest {
                        new_name: ProfileName::new("google-renamed").unwrap(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rename_resp.status(), StatusCode::OK);

    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/profiles")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let list: ProfileList = serde_json::from_slice(&read_body_bytes(list_resp).await).unwrap();
    assert!(list
        .profiles
        .iter()
        .any(|p| p.name.as_str() == "google-renamed"));

    // ---- Security Scope lifecycle ----
    let scope_doc = ScopeDocument {
        project: ProjectId::new("demo").unwrap(),
        repositories: vec!["/srv/demo".into()],
        test_environments: vec!["sandbox-1".into()],
        authorization: "Authorized owner security assessment".into(),
        permitted_operations: vec!["read".into(), "run-tests".into()],
        prohibited_targets: vec!["/srv/prod".into()],
        prohibited_operations: vec!["deploy".into()],
        data_classification: "internal".into(),
        data_policy: DataPolicy::Hybrid,
        network_allowlist: Vec::new(),
        max_minutes: Some(60),
        expires_at: now.add(Duration::from_secs(3600)),
    };
    let create_scope = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/security/scopes")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&CreateScopeRequest {
                        document: scope_doc,
                        revise: None,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_scope.status(), StatusCode::OK);
    let scope_view: ScopeView =
        serde_json::from_slice(&read_body_bytes(create_scope).await).unwrap();
    assert_eq!(scope_view.scope.state, ScopeState::Draft);

    // Approve current revision -> Approved.
    let approve_scope = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/security/scopes/{}/approve",
                    scope_view.scope.id
                ))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&ApproveScopeRequest {
                        revision: RevisionNumber(1),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(approve_scope.status(), StatusCode::OK);
    let approved_scope: ScopeView =
        serde_json::from_slice(&read_body_bytes(approve_scope).await).unwrap();
    assert_eq!(approved_scope.scope.state, ScopeState::Approved);
    assert!(approved_scope.approval.is_some());

    // Revoke scope -> Revoked.
    let revoke_scope = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/security/scopes/{}/revoke",
                    scope_view.scope.id
                ))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoke_scope.status(), StatusCode::OK);
    let revoked: ScopeView = serde_json::from_slice(&read_body_bytes(revoke_scope).await).unwrap();
    assert_eq!(revoked.scope.state, ScopeState::Revoked);

    // ---- Routing Simulation ----
    let sim_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/routing/simulate")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&SimulateRoutingRequest {
                        project: ProjectId::new("demo").unwrap(),
                        team: TeamName::new("adaptive").unwrap(),
                        goal: "Update README documentation".into(),
                        tasks: Vec::new(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sim_resp.status(), StatusCode::OK);
    let sim: SimulateRoutingResponse =
        serde_json::from_slice(&read_body_bytes(sim_resp).await).unwrap();
    assert_eq!(sim.results.len(), 1);
    assert_eq!(
        sim.results[0].selected.as_ref().map(|r| r.as_str()),
        Some("codex-economy")
    );

    // ---- Plan create -> lead submit -> reviewer clarify -> operator answer -> stale approve 409 -> current approve ----
    let plan_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/plans")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&CreatePlanRequest {
                        project: ProjectId::new("demo").unwrap(),
                        team: TeamName::new("adaptive").unwrap(),
                        goal: "Implement format_cents".into(),
                        constraints: vec!["integer arithmetic only".into()],
                        plan_review: None,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(plan_resp.status(), StatusCode::OK);
    let plan_view: PlanView = serde_json::from_slice(&read_body_bytes(plan_resp).await).unwrap();
    let plan_id = plan_view.plan.id;

    // Seed a run for lead + reviewer worker scopes.
    let run_id = RunId::new();
    state
        .store
        .insert_run(&Run {
            id: run_id,
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("adaptive").unwrap(),
            mode: RunMode::Standard,
            goal: Some("Implement format_cents".into()),
            plan_id: Some(plan_id),
            plan_review: PlanReviewMode::On,
            scope: None,
            base_commit: None,
            state: RunState::Planning,
            created_at: now,
            updated_at: now,
            coordinator_generation: 0,
            lead_ack: None,
            execute_on_approval: false,
            deadline_extension_minutes: 0,
        })
        .await
        .unwrap();

    let lead_id = state.plans.lock().await.leads[&plan_id];
    let reviewer_id = WorkerId::new();
    let broker = WorkerBroker::new(state.clone());

    let lead_scope = WorkerScope {
        run_id,
        worker_id: lead_id,
        task_id: None,
        plan_id: Some(plan_id),
        role: RoleName::new("lead").unwrap(),
        role_kind: RoleKind::Coordinator,
        profile: ProfileName::new("claude-lab").unwrap(),
        route: Some(RouteId::new("claude-strong").unwrap()),
    };
    let reviewer_scope = WorkerScope {
        run_id,
        worker_id: reviewer_id,
        task_id: None,
        plan_id: Some(plan_id),
        role: RoleName::new("plan-reviewer").unwrap(),
        role_kind: RoleKind::PlanReviewer,
        profile: ProfileName::new("codex-lab").unwrap(),
        route: Some(RouteId::new("codex-economy").unwrap()),
    };

    let content_v1 = PlanContent {
        summary: "Format cents cleanly".into(),
        tasks: vec![PlanTask {
            key: TaskKey::new("money-1").unwrap(),
            title: "Implement format_cents".into(),
            description: "Write pure integer formatting".into(),
            deliverables: vec!["money.py".into()],
            acceptance_checks: vec!["unittest passes".into()],
            depends_on: Vec::new(),
            complexity: ComplexityBand::Simple,
            risk: RiskLevel::Low,
            family: None,
            required_capabilities: BTreeSet::from([ModelCapability::Edit]),
            file_boundaries: vec!["money.py".into()],
        }],
        assumptions: Vec::new(),
        risks: Vec::new(),
        alternatives: Vec::new(),
        required_reviews: Vec::new(),
        verification: vec!["python3 -m unittest".into()],
        rollback: vec!["git revert HEAD".into()],
        estimated_workload: Some("small".into()),
    };

    // Lead submits rev 1.
    let sub1 = broker
        .submit_plan(
            &lead_scope,
            SubmitPlanRequest {
                content: content_v1.clone(),
                based_on: RevisionNumber(0),
            },
        )
        .await
        .unwrap();
    assert_eq!(sub1.revision.revision, RevisionNumber(1));

    assert_eq!(sub1.revision.basis.constraints, ["integer arithmetic only"]);
    let policy = state
        .config
        .read()
        .await
        .authorize_team(&plan_view.plan.project, &plan_view.plan.team)
        .unwrap();
    let assign_reviewer = || async {
        let mut reg = state.plans.lock().await;
        let debate = reg.debates.get_mut(&plan_id).unwrap();
        debate
            .begin(Some(reviewer_id), &policy, 0, state.clock.now())
            .unwrap();
        state
            .store
            .update_plan(debate.plan(), PlanState::ReviewPending)
            .await
            .unwrap();
    };
    assign_reviewer().await;

    // Reviewer submits a blocking finding and clarification question.
    broker
        .submit_plan_review(
            &reviewer_scope,
            SubmitPlanReviewRequest {
                revision: RevisionNumber(1),
                verdict: ReviewVerdict::Revise,
                findings: vec![rookery_core::api::worker::NewFinding {
                    id: Some("f1".into()),
                    severity: FindingSeverity::Blocking,
                    section_or_task: "money-1".into(),
                    evidence: "negative sign formatting unspecified".into(),
                    suggested_change: "Clarify -5 cents -> -0.05".into(),
                }],
                clarifications: vec![rookery_core::api::worker::NewClarification {
                    id: Some("q1".into()),
                    question: "Should -5 cents format as -0.05?".into(),
                    why_needed: "Negative formatting convention".into(),
                    options: vec!["-0.05".into(), "($0.05)".into()],
                    recommended_default: Some("-0.05".into()),
                    blocking: true,
                }],
                alternatives: Vec::new(),
            },
        )
        .await
        .unwrap();

    // Operator cannot approve while blocking question is unanswered (409).
    let blocked_approve = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/plans/{plan_id}/approve"))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&ApprovePlanRequest {
                        revision: RevisionNumber(1),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(blocked_approve.status(), StatusCode::CONFLICT);

    // Fetch plan view to get the question ID and answer it once.
    let pv_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/plans/{plan_id}"))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let pv: PlanView = serde_json::from_slice(&read_body_bytes(pv_resp).await).unwrap();
    assert_eq!(pv.questions.len(), 1);
    let qid = pv.questions[0].id;

    let ans_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/plans/{plan_id}/questions/{qid}/answer"))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&AnswerQuestionRequest {
                        answer: "Yes, use -0.05".into(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ans_resp.status(), StatusCode::OK);

    // Answering the same question a second time returns 409 Conflict!
    let ans_dup = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/plans/{plan_id}/questions/{qid}/answer"))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&AnswerQuestionRequest {
                        answer: "Changed my mind".into(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ans_dup.status(), StatusCode::CONFLICT);

    // Lead reads decision, submits revision 2, reviewer approves rev 2.
    let decision = broker.read_decision(&lead_scope, qid).await.unwrap();
    assert!(decision.decision.is_some());

    let mut content_v2 = content_v1;
    content_v2.summary = "Format cents with -0.05 for negative values".into();
    let sub2 = broker
        .submit_plan(
            &lead_scope,
            SubmitPlanRequest {
                content: content_v2,
                based_on: RevisionNumber(1),
            },
        )
        .await
        .unwrap();
    assert_eq!(sub2.revision.revision, RevisionNumber(2));
    assign_reviewer().await;

    broker
        .submit_plan_review(
            &reviewer_scope,
            SubmitPlanReviewRequest {
                revision: RevisionNumber(2),
                verdict: ReviewVerdict::Approve,
                findings: Vec::new(),
                clarifications: Vec::new(),
                alternatives: Vec::new(),
            },
        )
        .await
        .unwrap();

    // Approving stale revision 1 fails with 409!
    let stale_app = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/plans/{plan_id}/approve"))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&ApprovePlanRequest {
                        revision: RevisionNumber(1),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_app.status(), StatusCode::CONFLICT);

    // Approving current revision 2 succeeds!
    let ok_app = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/plans/{plan_id}/approve"))
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, &auth_hdr)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&ApprovePlanRequest {
                        revision: RevisionNumber(2),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_app.status(), StatusCode::OK);
    let final_pv: PlanView = serde_json::from_slice(
        &read_body_bytes(
            app.clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/v1/plans/{plan_id}"))
                        .header(header::HOST, "127.0.0.1:8080")
                        .header(header::AUTHORIZATION, &auth_hdr)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await,
    )
    .unwrap();
    assert_eq!(final_pv.plan.state, PlanState::Approved);
    assert!(final_pv.blocked_reason.is_none());

    // ---- Live SSE & Last-Event-ID resume ----
    let running = state
        .clone()
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();

    let ev_before = running
        .state
        .events
        .emit(
            None,
            Actor::Daemon,
            EventKind::Diagnostic {
                level: "info".into(),
                message: "sse-before".into(),
            },
        )
        .await
        .unwrap();
    let ev_after = running
        .state
        .events
        .emit(
            None,
            Actor::Daemon,
            EventKind::Diagnostic {
                level: "info".into(),
                message: "sse-after".into(),
            },
        )
        .await
        .unwrap();

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sse_resp = client
        .get(format!("{}/v1/events", running.operator_url()))
        .header(header::AUTHORIZATION, &auth_hdr)
        .header("Last-Event-ID", ev_before.sequence.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let chunk = tokio::time::timeout(Duration::from_secs(3), sse_resp.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&chunk);
    assert!(
        text.contains(&format!("id: {}", ev_after.sequence)),
        "{text}"
    );
    assert!(text.contains("sse-after"), "{text}");
    assert!(!text.contains("sse-before"), "{text}");

    running.shutdown().await;
}

#[tokio::test]
async fn worker_api_and_mcp_boundaries_and_messaging() {
    let dir = TempDir::new().unwrap();
    let state = make_daemon(&dir, None).await;
    let now = state.clock.now();

    let run_a = RunId::new();
    let run_b = RunId::new();
    for rid in [run_a, run_b] {
        state
            .store
            .insert_run(&Run {
                id: rid,
                project: ProjectId::new("demo").unwrap(),
                team: TeamName::new("adaptive").unwrap(),
                mode: RunMode::Standard,
                goal: Some("test".into()),
                plan_id: None,
                plan_review: PlanReviewMode::Off,
                scope: None,
                base_commit: None,
                state: RunState::Running,
                created_at: now,
                updated_at: now,
                coordinator_generation: 0,
                lead_ack: None,
                execute_on_approval: false,
                deadline_extension_minutes: 0,
            })
            .await
            .unwrap();
    }

    let w1 = WorkerId::new();
    let w2 = WorkerId::new();
    let w_other = WorkerId::new();
    for (wid, rid, role, rk) in [
        (w1, run_a, "lead", RoleKind::Coordinator),
        (w2, run_a, "developer", RoleKind::Developer),
        (w_other, run_b, "developer", RoleKind::Developer),
    ] {
        state
            .store
            .insert_worker(&Worker {
                id: wid,
                run_id: rid,
                role: RoleName::new(role).unwrap(),
                role_kind: rk,
                profile: ProfileName::new("codex-lab").unwrap(),
                route: Some(RouteId::new("codex-economy").unwrap()),
                provider: ProviderKind::Codex,
                harness: HarnessKind::Codex,
                task_id: None,
                state: WorkerState::Idle,
                session_id: None,
                workspace: None,
                process: None,
                restarts: 0,
                observed_identity: None,
                last_activity: Some(now),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
    }

    let scope1 = WorkerScope {
        run_id: run_a,
        worker_id: w1,
        task_id: None,
        plan_id: None,
        role: RoleName::new("lead").unwrap(),
        role_kind: RoleKind::Coordinator,
        profile: ProfileName::new("codex-lab").unwrap(),
        route: Some(RouteId::new("codex-economy").unwrap()),
    };
    let scope2 = WorkerScope {
        run_id: run_a,
        worker_id: w2,
        task_id: None,
        plan_id: None,
        role: RoleName::new("developer").unwrap(),
        role_kind: RoleKind::Developer,
        profile: ProfileName::new("codex-lab").unwrap(),
        route: Some(RouteId::new("codex-economy").unwrap()),
    };

    let tok1 = state
        .auth
        .issue_worker_credential(scope1.clone(), None, None)
        .await
        .unwrap();
    let tok2 = state
        .auth
        .issue_worker_credential(scope2.clone(), None, None)
        .await
        .unwrap();
    let op_tok = state.auth.operator_token().to_owned();

    let worker_app = state.worker_router();

    // 1. Operator token is STRICTLY REJECTED on the worker API.
    let op_on_worker = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/worker/v1/peers")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {op_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(op_on_worker.status(), StatusCode::UNAUTHORIZED);

    // 2. Worker list_peers only sees workers in run_a (never run_b).
    let peers_resp = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/worker/v1/peers")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(peers_resp.status(), StatusCode::OK);
    let peers: PeerList = serde_json::from_slice(&read_body_bytes(peers_resp).await).unwrap();
    assert_eq!(peers.peers.len(), 2);
    assert!(!peers.peers.iter().any(|p| p.worker_id == w_other));

    // 3. Sending kind="operator" is rejected as 400 bad_request ApiError (NEVER 422!).
    let bad_kind = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/worker/v1/messages")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "to": w2,
                        "body": "spoofed",
                        "kind": "operator"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_kind.status(), StatusCode::BAD_REQUEST);
    let api_err: ApiError = serde_json::from_slice(&read_body_bytes(bad_kind).await).unwrap();
    assert_eq!(api_err.code, ErrorCode::BadRequest);

    // 4. Cross-run send_message is denied with 403 Forbidden.
    let cross_run = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/worker/v1/messages")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&SendMessageRequest {
                        to: w_other,
                        task_id: None,
                        body: "cross run leak".into(),
                        correlation_id: None,
                        kind: None,
                        idempotency_key: Some(IdempotencyKey("k-cross".into())),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_run.status(), StatusCode::FORBIDDEN);

    // 5. Idempotent send_message + conflict on mismatched content + check + ack.
    let req_msg = SendMessageRequest {
        to: w2,
        task_id: None,
        body: "Should -5 produce -0.05?".into(),
        correlation_id: None,
        kind: Some(rookery_core::api::worker::PeerMessageKind::Question),
        idempotency_key: Some(IdempotencyKey("q-1".into())),
    };
    let send1 = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/worker/v1/messages")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&req_msg).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(send1.status(), StatusCode::OK);
    let sent1: SendMessageResponse = serde_json::from_slice(&read_body_bytes(send1).await).unwrap();
    assert_eq!(sent1.state, MessageState::Pending);

    // Identical retry -> same message_id.
    let send_retry = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/worker/v1/messages")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&req_msg).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let sent_retry: SendMessageResponse =
        serde_json::from_slice(&read_body_bytes(send_retry).await).unwrap();
    assert_eq!(sent_retry.message_id, sent1.message_id);

    // Same key, different body -> 409 conflict.
    let mut bad_retry = req_msg.clone();
    bad_retry.body = "different body".into();
    let conflict_resp = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/worker/v1/messages")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&bad_retry).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);

    // w2 checks messages -> transitions Pending -> Delivered.
    let check_resp = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/worker/v1/messages?after_sequence=0")
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok2}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(check_resp.status(), StatusCode::OK);
    let inbox: CheckMessagesResponse =
        serde_json::from_slice(&read_body_bytes(check_resp).await).unwrap();
    assert_eq!(inbox.messages.len(), 1);
    assert_eq!(inbox.messages[0].message_id, sent1.message_id);

    // Wrong worker (w1) cannot ack w2's message -> 409 Conflict.
    let wrong_ack = worker_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/worker/v1/messages/{}/ack", sent1.message_id))
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_ack.status(), StatusCode::CONFLICT);

    // Correct recipient (w2) acks message -> Acked.
    let ok_ack = worker_app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/worker/v1/messages/{}/ack", sent1.message_id))
                .header(header::HOST, "127.0.0.1:9000")
                .header(header::AUTHORIZATION, format!("Bearer {tok2}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_ack.status(), StatusCode::OK);
    let acked: AckMessageResponse = serde_json::from_slice(&read_body_bytes(ok_ack).await).unwrap();
    assert_eq!(acked.state, MessageState::Acked);

    // 6. MCP server: direct, loopback HTTP, and Unix domain socket transports!
    assert_eq!(RookeryMcpServer::tool_definitions().len(), 18);
    let direct_mcp = RookeryMcpServer::direct(WorkerBroker::new(state.clone()), scope1.clone());
    let pub_val = direct_mcp
        .dispatch_tool(
            "publish_knowledge",
            serde_json::from_value(json!({"key": "spec", "value": "integer cents"})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pub_val["entry"]["key"], "spec");

    // Loopback HTTP MCP forwarding
    let running = state
        .clone()
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let http_mcp = RookeryMcpServer::http(running.worker_url(), tok2.clone()).unwrap();
    let read_val = http_mcp
        .dispatch_tool(
            "read_knowledge",
            serde_json::from_value(json!({"key": "spec"})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_val["entry"]["value"], "integer cents");

    // Unix domain socket private broker forwarding (pinned to w2; w1 token denied!)
    #[cfg(unix)]
    {
        let sock_path = dir.path().join("broker.sock");
        let listener = Arc::new(tokio::net::UnixListener::bind(&sock_path).unwrap());
        let handle = rookery_server::worker_api::spawn_unix_broker(
            running.state.clone(),
            w2,
            Arc::clone(&listener),
        );

        let unix_mcp_w2 = RookeryMcpServer::unix_socket(sock_path.clone(), tok2);
        let peers_val: Value = unix_mcp_w2.dispatch_tool("list_peers", None).await.unwrap();
        assert_eq!(peers_val["peers"].as_array().unwrap().len(), 2);

        // Token belonging to w1 must be denied on w2's pinned Unix socket!
        let unix_mcp_w1 = RookeryMcpServer::unix_socket(sock_path, tok1);
        let denied = unix_mcp_w1
            .dispatch_tool("list_peers", None)
            .await
            .unwrap_err();
        assert_eq!(denied.code, ErrorCode::Forbidden);

        handle.abort();
    }

    running.shutdown().await;
}

#[test]
fn worker_credentials_stay_on_loopback() {
    for address in [
        "https://example.org",
        "http://192.0.2.1",
        "http://127.0.0.1@outside.example",
        "http://127.0.0.1:8080/path",
        "http://localhost.invalid",
    ] {
        assert!(RookeryMcpServer::http(address.to_owned(), "test".into()).is_err());
    }
    assert!(RookeryMcpServer::http("http://[::1]:8000".into(), "test".into()).is_ok());
}

#[cfg(unix)]
#[tokio::test]
async fn operator_token_rotation_replaces_symlink_without_writing_through_it() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("unrelated");
    std::fs::write(&target, "unchanged").unwrap();
    let path = dir.path().join("operator.token");
    symlink(&target, &path).unwrap();
    let _auth =
        rookery_server::AuthManager::new(dir.path(), Arc::new(rookery_core::traits::SystemClock))
            .await
            .unwrap();
    assert_eq!(std::fs::read_to_string(target).unwrap(), "unchanged");
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert!(!path.is_symlink());
}
