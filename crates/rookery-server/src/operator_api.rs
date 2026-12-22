//! Loopback Operator API v1 (`/v1/*`) and embedded dashboard router.
//!
//! Implements every endpoint specified in `docs/contracts/operator-api.md` and
//! mounts the embedded dashboard fallback per `docs/contracts/dashboard-embedding.md`.

use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::Arc,
};

use axum::{
    extract::{DefaultBodyLimit, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use rookery_core::{
    api::{
        operator::{
            paths, AddModelRequest, AddProfileRequest, AnswerQuestionRequest,
            AnswerQuestionResponse, ApprovalDecision, ApprovalList, ApprovalView,
            ApprovePlanRequest, ApproveScopeRequest, BootstrapCodeResponse, BootstrapRequest,
            CheckStatus, CleanupResponse, CreatePlanRequest, CreateRunRequest, CreateRunResponse,
            CreateScopeRequest, DaemonStatus, DaemonStopRequest, DecisionList, DiscoverRequest,
            DiscoverResponse, DoctorCheck, DoctorReport, DryRunReport, DryRunRole,
            EventStreamQuery, LocalModelView, LogsQuery, LogsResponse, MessageAccepted,
            ModelDoctorRequest, ModelList, OperatorMessageRequest, PlanView, PoolList, ProfileList,
            ReauthenticateResponse, RecoveryActionResponse, RenameProfileRequest,
            ResolveApprovalRequest, ResumeRecoveryRequest, RouteList, RoutesHealth,
            RoutingExplanation, RunControlResponse, RunList, RunListQuery, RunRecovery, RunStatus,
            RunUsage, ScopeView, SimulateRecoveryRequest, SimulateRecoveryResponse,
            SimulateRoutingRequest, SimulateRoutingResponse, StopReport, UsageQuery,
            VerifyProfileResponse, VerifyRouteResponse,
        },
        Ack, API_VERSION, MAX_REQUEST_BYTES,
    },
    budget::{preflight, Preflight, PreflightInputs, PreflightRole, UsageVector},
    config::{
        EffectivePolicy, InferenceBackend, LocalFallback, LocalModelConfig, ProfileBinding,
        RouteSelection, RuntimeKind,
    },
    domain::{
        approval::{Approval, ApprovalState, ApprovalSubject},
        catalog::{ModelSelector, RouteEntry},
        event::EventKind,
        message::{MessageKind, NewMessage},
        plan::{Plan, PlanReviewMode, PlanState},
        profile::{ObservedIdentity, Profile, VerificationStatus},
        provider::{Actor, BillingMode, HarnessKind, ModelCapability, ProviderKind},
        review::{Answer, Decision, DecisionSubject},
        run::{Run, RunMode, RunState},
        security::{ScopeRef, ScopeState},
        worker::RoleKind,
        StateMachine,
    },
    ids::{
        ApprovalId, CommitSha, IdempotencyKey, LocalModelRef, PlanId, ProfileName, QuestionId,
        RevisionNumber, RoleName, RouteId, RunId, RuntimeLabel, ScopeId, TaskId, TeamName,
        WorkerId,
    },
    planning::{self, Debate},
    policy::{PolicyDecision, PolicyEngine},
    redact::redact,
    routing::{
        binding_digest, Requirements, Router as TaskRouter, Snapshot, Status as RouteStatus,
    },
    security::Scope,
    traits::{
        adapter::{DiscoveredModel, FailureClass, ModelAccess, PermissionMode, WorkerAssignment},
        runtime::{CommandSpec, ProcessLauncher, Workspace},
        store::{
            ApprovalStore, BudgetStore, EventStore, MessageStore, PlanStore, ProfileStore,
            RunFilter, RunStore, ScopeStore, Store, TaskStore, WorkerStore,
        },
    },
};
use serde::Deserialize;

use crate::{
    auth::{security_middleware, AuthManager},
    dashboard::serve_dashboard,
    error::{ApiJson, ApiPath, ApiQuery, ServerError},
    events::{event_matches_agent, EventBus},
    state::DaemonState,
};

/// Build the complete Operator API + embedded dashboard Axum router.
pub fn router(state: DaemonState) -> Router {
    let authed_v1 = Router::new()
        .route(paths::DAEMON_STATUS, get(daemon_status))
        .route(paths::DAEMON_STOP, post(daemon_stop))
        .route(paths::DOCTOR, get(doctor))
        // Profiles
        .route(paths::PROFILES, get(list_profiles).post(add_profile))
        .route(paths::PROFILE, delete(remove_profile))
        .route(paths::PROFILE_VERIFY, post(verify_profile))
        .route(paths::PROFILE_REAUTH, post(reauthenticate_profile))
        .route(paths::PROFILE_RENAME, post(rename_profile))
        // Local models
        .route(paths::MODELS, get(list_models).post(add_model))
        .route(paths::MODELS_DOCTOR, post(models_doctor))
        // Catalog
        .route(paths::CATALOG_ROUTES, get(list_catalog_routes))
        .route(paths::CATALOG_ROUTE, get(show_catalog_route))
        .route(paths::CATALOG_ROUTE_VERIFY, post(verify_catalog_route))
        .route(paths::CATALOG_DISCOVER, post(discover_catalog))
        // Security scopes
        .route(paths::SCOPES, post(create_scope))
        .route(paths::SCOPE, get(show_scope))
        .route(paths::SCOPE_APPROVE, post(approve_scope))
        .route(paths::SCOPE_REVOKE, post(revoke_scope))
        // Runs
        .route(paths::RUNS, get(list_runs).post(create_run))
        .route(paths::RUN, get(get_run))
        .route(paths::RUN_LOGS, get(run_logs))
        .route(paths::RUN_PAUSE, post(pause_run))
        .route(paths::RUN_RESUME, post(resume_run))
        .route(paths::RUN_STOP, post(stop_run))
        .route(paths::RUN_CLEANUP, post(cleanup_run))
        .route(paths::RUN_USAGE, get(run_usage))
        .route(paths::RUN_DECISIONS, get(run_decisions))
        .route(paths::RUN_AGENT_MESSAGES, post(send_operator_message))
        .route(paths::RUN_AGENT_ATTACH, get(attach_agent))
        .route(paths::RUN_TASK_ROUTING, get(task_routing))
        // Routing
        .route(paths::ROUTING_SIMULATE, post(simulate_routing))
        // Plans
        .route(paths::PLANS, post(create_plan))
        .route(paths::PLAN, get(show_plan))
        .route(paths::PLAN_REVIEW, post(request_plan_review))
        .route(paths::PLAN_ANSWER, post(answer_plan_question))
        .route(paths::PLAN_APPROVE, post(approve_plan))
        // Approvals
        .route(paths::APPROVALS, get(list_approvals))
        .route(paths::APPROVAL_RESOLVE, post(resolve_approval))
        // Live SSE event stream
        .route(paths::EVENTS, get(events_stream))
        // Resilience operator surfaces (Task 12).
        .route(paths::ROUTES_HEALTH, get(routes_health))
        .route(paths::POOLS, get(list_pools))
        .route(paths::RUN_RECOVERY, get(run_recovery))
        .route(paths::RUN_TASK_RECOVERY_RESUME, post(resume_recovery))
        .route(paths::RECOVERY_SIMULATE, post(simulate_recovery))
        .route(paths::RUN_LEAD_REPLACE, post(replace_lead))
        .route(paths::RUN_TASK_REVIEWER_REPLACE, post(replace_reviewer))
        .route(paths::PLAN_REVIEWER_REPLACE, post(replace_plan_reviewer))
        .route(paths::TASK_CRITERION_WAIVE, post(waive_criterion))
        .route(paths::TASK_CRITERIA_RECHECK, post(recheck_criteria))
        .route(paths::TASK_RESUME, post(resume_task))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            operator_auth_middleware,
        ));

    Router::new()
        .route("/health", get(health))
        .route(paths::AUTH_BOOTSTRAP_CODE, post(mint_bootstrap_code))
        .route(paths::AUTH_BOOTSTRAP, post(exchange_bootstrap))
        .merge(authed_v1)
        // Explicit JSON 404 for unknown API paths so dashboard SPA fallback never intercepts them.
        .route("/v1/{*rest}", axum::routing::any(api_not_found))
        .route("/worker/{*rest}", axum::routing::any(api_not_found))
        .fallback(get(serve_dashboard))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .layer(middleware::from_fn(security_middleware))
        .with_state(state)
}

async fn operator_auth_middleware(
    State(state): State<DaemonState>,
    req: Request,
    next: Next,
) -> Response {
    if let Err(err) = state
        .auth
        .verify_operator_request(req.headers(), req.uri().query())
        .await
    {
        return err.into_response();
    }
    next.run(req).await
}

async fn api_not_found() -> ServerError {
    ServerError::not_found("unknown API endpoint")
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

// ---- Auth bootstrap --------------------------------------------------------

/// `POST /v1/auth/bootstrap-code` — requires the operator bearer token ONLY
/// (session cookies are rejected here per `docs/contracts/operator-api.md`).
async fn mint_bootstrap_code(
    State(state): State<DaemonState>,
    headers: HeaderMap,
) -> Result<Json<BootstrapCodeResponse>, ServerError> {
    state.auth.verify_operator_bearer(&headers)?;
    Ok(Json(state.auth.mint_bootstrap_code().await))
}

/// `POST /v1/auth/bootstrap` — exchange single-use code for an HttpOnly
/// SameSite=Strict session cookie.
async fn exchange_bootstrap(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<BootstrapRequest>,
) -> Result<Response, ServerError> {
    let session_id = state.auth.exchange_bootstrap_code(&req.code).await?;
    let cookie = AuthManager::session_cookie_header(&session_id);
    let mut resp = Json(Ack { ok: true }).into_response();
    if let Ok(val) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, val);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

// ---- Daemon / Doctor -------------------------------------------------------

async fn daemon_status(
    State(state): State<DaemonState>,
) -> Result<Json<DaemonStatus>, ServerError> {
    let runs = state.store.list_runs(&RunFilter::default()).await?;
    let mut active_runs = 0u32;
    let mut active_workers = 0u32;
    for run in &runs {
        if !run.state.is_terminal() {
            active_runs = active_runs.saturating_add(1);
            let workers = state.store.list_workers(run.id).await?;
            let live = workers.iter().filter(|w| !w.state.is_terminal()).count() as u32;
            active_workers = active_workers.saturating_add(live);
        }
    }
    let bind = state.bind_addr.read().await.clone();
    Ok(Json(DaemonStatus {
        version: env!("CARGO_PKG_VERSION").to_owned(),
        api_version: API_VERSION.to_owned(),
        pid: std::process::id(),
        started_at: state.started_at,
        bind,
        active_runs,
        active_workers,
    }))
}

async fn daemon_stop(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<DaemonStopRequest>,
) -> Result<Json<StopReport>, ServerError> {
    let report = state.scheduler.stop_daemon(req.mode).await?;
    let shutdown_state = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        shutdown_state.trigger_shutdown();
    });
    Ok(Json(report))
}

async fn doctor(State(state): State<DaemonState>) -> Result<Json<DoctorReport>, ServerError> {
    let mut checks = Vec::new();

    // 1. Store connectivity
    match state.store.list_profiles().await {
        Ok(profiles) => checks.push(DoctorCheck {
            name: "daemon.store".into(),
            status: CheckStatus::Ok,
            detail: format!("SQLite store reachable ({} profile(s))", profiles.len()),
            remedy: None,
        }),
        Err(e) => checks.push(DoctorCheck {
            name: "daemon.store".into(),
            status: CheckStatus::Fail,
            detail: redact(&e.to_string()).into_owned(),
            remedy: Some("Verify state directory permissions and SQLite integrity".into()),
        }),
    }

    // 2. Operator token file permissions
    let token_path = state.token_path();
    let token_ok = check_private_perms(token_path);
    checks.push(DoctorCheck {
        name: "daemon.operator_token".into(),
        status: if token_ok {
            CheckStatus::Ok
        } else {
            CheckStatus::Warn
        },
        detail: if token_ok {
            "operator token file present with restricted permissions".into()
        } else {
            "operator token file missing or has overly permissive mode".into()
        },
        remedy: if token_ok {
            None
        } else {
            Some("Ensure operator.token has mode 0600 inside a 0700 directory".into())
        },
    });

    // 3. Machine config summary
    let cfg = state.config.read().await;
    checks.push(DoctorCheck {
        name: "config.runtimes".into(),
        status: if cfg.machine.runtimes.is_empty() {
            CheckStatus::Warn
        } else {
            CheckStatus::Ok
        },
        detail: format!("{} runtime(s) configured", cfg.machine.runtimes.len()),
        remedy: None,
    });
    checks.push(DoctorCheck {
        name: "config.routes".into(),
        status: CheckStatus::Ok,
        detail: format!(
            "{} route(s) configured, {} verified",
            cfg.machine.model_routes.len(),
            cfg.machine
                .model_routes
                .keys()
                .filter(|id| cfg.route_verification(id).is_verified())
                .count()
        ),
        remedy: None,
    });

    Ok(Json(DoctorReport { checks }))
}

fn check_private_perms(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o077 == 0
    }
    #[cfg(not(unix))]
    {
        meta.is_file()
    }
}

// ---- Profiles --------------------------------------------------------------

async fn list_profiles(State(state): State<DaemonState>) -> Result<Json<ProfileList>, ServerError> {
    let profiles = state.store.list_profiles().await?;
    Ok(Json(ProfileList { profiles }))
}

async fn add_profile(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<AddProfileRequest>,
) -> Result<Json<Profile>, ServerError> {
    let harness = req.harness.unwrap_or_else(|| default_harness(req.provider));
    if !harness.supported_providers().contains(&req.provider) {
        return Err(ServerError::bad_request(format!(
            "harness `{harness}` does not support provider `{}`",
            req.provider
        )));
    }
    let runtime = req
        .runtime
        .unwrap_or_else(|| RuntimeLabel::new("native-attended").expect("valid label"));
    let now = state.clock.now();
    let profile = Profile {
        name: req.name.clone(),
        provider: req.provider,
        harness,
        runtime: runtime.clone(),
        account_ref: req.account_ref.clone(),
        local_model: req.model_ref.clone(),
        default_route: None,
        verification: VerificationStatus::Unverified,
        observed_identity: None,
        created_at: now,
        updated_at: now,
    };
    state.store.upsert_profile(&profile).await?;
    {
        let mut cfg = state.config.write().await;
        cfg.machine.bindings.insert(
            req.name,
            ProfileBinding {
                provider: req.provider,
                harness,
                runtime,
                account_ref: req.account_ref,
                model_ref: req.model_ref,
                default_route: None,
                executable: None,
                usage_cap: None,
            },
        );
    }
    Ok(Json(profile))
}

async fn remove_profile(
    State(state): State<DaemonState>,
    ApiPath(name): ApiPath<ProfileName>,
) -> Result<Json<Ack>, ServerError> {
    if state.store.profile_in_active_use(&name).await? {
        return Err(ServerError::conflict(format!(
            "profile `{name}` is referenced by an active run"
        )));
    }
    state.store.remove_profile(&name).await?;
    state.config.write().await.machine.bindings.remove(&name);
    Ok(Json(Ack { ok: true }))
}

async fn rename_profile(
    State(state): State<DaemonState>,
    ApiPath(old_name): ApiPath<ProfileName>,
    ApiJson(req): ApiJson<RenameProfileRequest>,
) -> Result<Json<Profile>, ServerError> {
    if state.store.profile_in_active_use(&old_name).await? {
        return Err(ServerError::conflict(format!(
            "profile `{old_name}` is referenced by an active run"
        )));
    }
    state.store.rename_profile(&old_name, &req.new_name).await?;
    {
        let mut cfg = state.config.write().await;
        if let Some(binding) = cfg.machine.bindings.remove(&old_name) {
            cfg.machine.bindings.insert(req.new_name.clone(), binding);
        }
    }
    let updated = state.store.get_profile(&req.new_name).await?;
    Ok(Json(updated))
}

async fn reauthenticate_profile(
    State(state): State<DaemonState>,
    ApiPath(name): ApiPath<ProfileName>,
) -> Result<Json<ReauthenticateResponse>, ServerError> {
    let mut profile = state.store.get_profile(&name).await?;
    if state.store.profile_in_active_use(&name).await? {
        return Err(ServerError::conflict(format!(
            "profile `{name}` is referenced by an active run; stop or complete active runs before reauthenticating"
        )));
    }
    let now = state.clock.now();
    profile.verification = VerificationStatus::Stale { since: now };
    profile.updated_at = now;
    state.store.upsert_profile(&profile).await?;

    let (command, instructions) = match profile.harness {
        HarnessKind::ClaudeCode => (
            vec!["claude".into(), "auth".into(), "login".into()],
            "Run the native Claude Code login command inside the profile's isolated config directory; rookery never handles credentials.",
        ),
        HarnessKind::Codex => (
            vec!["codex".into(), "login".into()],
            "Run the native Codex CLI login command inside the profile's CODEX_HOME; rookery never handles credentials.",
        ),
        HarnessKind::Antigravity => (
            vec!["agy".into(), "auth".into(), "login".into()],
            "Run the native Antigravity login command inside the profile's runtime; rookery never handles credentials.",
        ),
        HarnessKind::QwenCode => (
            vec!["qwen".into(), "--version".into()],
            "Local Qwen Code profiles authenticate against the configured private local endpoint and need no cloud login.",
        ),
        HarnessKind::Opencode => (
            vec!["opencode".into(), "--version".into()],
            "Local OpenCode profiles use the configured private local endpoint and need no cloud login.",
        ),
    };

    Ok(Json(ReauthenticateResponse {
        profile: name,
        command,
        instructions: instructions.to_owned(),
    }))
}

#[derive(Default, Deserialize)]
struct VerificationQuery {
    #[serde(default)]
    attest_calibration: bool,
}

async fn verify_profile(
    State(state): State<DaemonState>,
    ApiPath(name): ApiPath<ProfileName>,
    ApiQuery(query): ApiQuery<VerificationQuery>,
) -> Result<Json<VerifyProfileResponse>, ServerError> {
    let mut profile = state.store.get_profile(&name).await?;
    let now = state.clock.now();

    let probe_result = probe_profile_binding(&state, &profile, query.attest_calibration).await;
    match probe_result {
        Ok((evidence, identity)) => {
            profile.verification = VerificationStatus::Verified { at: now, evidence };
            profile.observed_identity = Some(identity.clone());
            profile.updated_at = now;
            state.store.upsert_profile(&profile).await?;
            Ok(Json(VerifyProfileResponse {
                profile: name,
                status: profile.verification,
                identity: Some(identity),
            }))
        }
        Err(reason) => {
            profile.verification = VerificationStatus::Failed {
                at: now,
                reason: redact(&reason).into_owned(),
            };
            profile.updated_at = now;
            state.store.upsert_profile(&profile).await?;
            Ok(Json(VerifyProfileResponse {
                profile: name,
                status: profile.verification,
                identity: profile.observed_identity,
            }))
        }
    }
}

async fn probe_profile_binding(
    state: &DaemonState,
    profile: &Profile,
    attended: bool,
) -> Result<(String, ObservedIdentity), String> {
    let now = state.clock.now();
    let cfg = state.config.read().await;
    let binding = cfg
        .machine
        .bindings
        .get(&profile.name)
        .ok_or_else(|| format!("profile `{}` has no trusted machine binding", profile.name))?;

    let executable = binding.executable.clone().ok_or_else(|| {
        format!(
            "profile `{}` has no configured executable path",
            profile.name
        )
    })?;

    let local_endpoint = binding
        .model_ref
        .as_ref()
        .and_then(|m| cfg.machine.local_models.get(m))
        .map(|lm| lm.endpoint.clone());

    let model_selector = match (&binding.model_ref, &binding.default_route) {
        (Some(m), _) => ModelSelector::Local {
            model_ref: m.clone(),
        },
        (None, Some(route_id)) => cfg
            .machine
            .model_routes
            .get(route_id)
            .and_then(|r| r.model_id.clone())
            .map(|model_id| ModelSelector::Provider { model_id })
            .unwrap_or_else(|| ModelSelector::Provider {
                model_id: "default".into(),
            }),
        (None, None) => ModelSelector::Provider {
            model_id: "default".into(),
        },
    };
    let route_id = binding
        .default_route
        .clone()
        .unwrap_or_else(|| RouteId::new("probe-route").expect("valid route"));
    drop(cfg);

    let adapter = state
        .adapters
        .read()
        .await
        .get(profile.harness)
        .ok_or_else(|| format!("no adapter registered for {}", profile.harness))?;

    let probe_dir = state.state_dir.join("probes");
    let _ = tokio::fs::create_dir_all(&probe_dir).await;
    let launcher = DirectProbeLauncher::new(probe_dir.clone());
    let probe = adapter
        .probe(&launcher, &executable)
        .await
        .map_err(|e| e.to_string())?;
    if !probe.compatible {
        return Err(format!(
            "harness {} version {:?} is not compatible with pinned version",
            profile.harness, probe.version
        ));
    }

    let workspace = Workspace {
        id: rookery_core::ids::WorkspaceId::new(),
        run_id: RunId::new(),
        worker_id: WorkerId::new(),
        runtime: profile.runtime.clone(),
        kind: RuntimeKind::Native,
        root: probe_dir.clone(),
        branch: None,
        base_commit: CommitSha::new("0000000000000000000000000000000000000000").expect("sha"),
        temp_dir: probe_dir.clone(),
        config_dir: probe_dir,
        read_only: true,
        created_at: now,
    };
    let assignment = WorkerAssignment {
        run_id: workspace.run_id,
        worker_id: workspace.worker_id,
        task_id: None,
        role: RoleName::new("probe").expect("valid"),
        role_kind: RoleKind::Reviewer,
        profile: profile.name.clone(),
        provider: profile.provider,
        harness: profile.harness,
        route: route_id,
        model: model_selector,
        account_ref: profile.account_ref.clone(),
        local_endpoint,
        executable,
        workspace,
        permission_mode: PermissionMode::ReadOnly,
        mcp: None,
        env: Default::default(),
        account_proxy: None,
    };

    let report = adapter
        .verify_profile(&launcher, &assignment)
        .await
        .map_err(|e| e.to_string())?;
    if !attended {
        return Err("attended calibration required: verify account, billing, model and a successful broker tool call before using --attest-calibration".into());
    }
    let evidence = format!(
        "attended calibration passed; harness={} version={} automatic={}",
        profile.harness,
        probe.version.as_deref().unwrap_or("unknown"),
        report.automatic
    );
    Ok((evidence, report.identity))
}

// ---- Local Models ----------------------------------------------------------

async fn list_models(State(state): State<DaemonState>) -> Result<Json<ModelList>, ServerError> {
    let cfg = state.config.read().await;
    let mut models = Vec::new();
    for (name, lm) in &cfg.machine.local_models {
        let profiles: Vec<ProfileName> = cfg
            .machine
            .bindings
            .iter()
            .filter(|(_, b)| b.model_ref.as_ref() == Some(name))
            .map(|(p, _)| p.clone())
            .collect();
        models.push(LocalModelView {
            name: name.clone(),
            profiles,
            backend: lm.backend,
            model: lm.model.clone(),
            endpoint: lm.endpoint.clone(),
            max_concurrent: lm.max_concurrent,
            max_context_tokens: lm.max_context_tokens,
            capabilities: lm.capabilities.iter().copied().collect(),
        });
    }
    Ok(Json(ModelList { models }))
}

async fn add_model(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<AddModelRequest>,
) -> Result<Json<LocalModelView>, ServerError> {
    let mut profile = state.store.get_profile(&req.profile).await?;
    if profile.provider != ProviderKind::Local {
        return Err(ServerError::bad_request(format!(
            "profile `{}` is provider `{}`, expected `local`",
            req.profile, profile.provider
        )));
    }
    let model_ref = profile.local_model.clone().unwrap_or_else(|| {
        let sanitized: String = req
            .model
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c.to_ascii_lowercase()
                } else {
                    '-'
                }
            })
            .collect();
        let trimmed = sanitized.trim_matches('-');
        let label = if trimmed.is_empty() {
            "local-model"
        } else {
            trimmed
        };
        LocalModelRef::new(label).unwrap_or_else(|_| LocalModelRef::new("local-model").unwrap())
    });

    let default_endpoint = match req.backend {
        InferenceBackend::Ollama => "http://127.0.0.1:11434",
        InferenceBackend::LlamaCpp => "http://127.0.0.1:8080",
        InferenceBackend::Vllm => "http://127.0.0.1:8000",
    };

    let view = {
        let mut cfg = state.config.write().await;
        let entry = cfg
            .machine
            .local_models
            .entry(model_ref.clone())
            .or_insert_with(|| LocalModelConfig {
                backend: req.backend,
                model: req.model.clone(),
                endpoint: default_endpoint.to_owned(),
                local_inference_only: true,
                max_concurrent: 1,
                max_context_tokens: 8192,
                capabilities: BTreeSet::from([
                    ModelCapability::Read,
                    ModelCapability::Review,
                    ModelCapability::Message,
                ]),
                allowed_projects: Vec::new(),
                fallback: LocalFallback::Pause,
            });
        entry.backend = req.backend;
        entry.model = req.model.clone();
        let view = LocalModelView {
            name: model_ref.clone(),
            profiles: vec![req.profile.clone()],
            backend: entry.backend,
            model: entry.model.clone(),
            endpoint: entry.endpoint.clone(),
            max_concurrent: entry.max_concurrent,
            max_context_tokens: entry.max_context_tokens,
            capabilities: entry.capabilities.iter().copied().collect(),
        };
        if let Some(binding) = cfg.machine.bindings.get_mut(&req.profile) {
            binding.model_ref = Some(model_ref.clone());
        }
        view
    };

    profile.local_model = Some(model_ref);
    profile.updated_at = state.clock.now();
    state.store.upsert_profile(&profile).await?;
    state.refresh_adapters().await;

    Ok(Json(view))
}

async fn models_doctor(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<ModelDoctorRequest>,
) -> Result<Json<DoctorReport>, ServerError> {
    let profile = state.store.get_profile(&req.profile).await?;
    let mut checks = Vec::new();
    let cfg = state.config.read().await;
    let Some(binding) = cfg.machine.bindings.get(&req.profile) else {
        checks.push(DoctorCheck {
            name: "model.binding".into(),
            status: CheckStatus::Fail,
            detail: format!("profile `{}` has no machine binding", req.profile),
            remedy: Some("Add a [bindings.<profile>] entry in machine.toml".into()),
        });
        return Ok(Json(DoctorReport { checks }));
    };
    let Some(model_ref) = binding.model_ref.as_ref() else {
        checks.push(DoctorCheck {
            name: "model.ref".into(),
            status: CheckStatus::Fail,
            detail: format!("profile `{}` is not bound to a local model", req.profile),
            remedy: Some("Set model_ref in [bindings.<profile>]".into()),
        });
        return Ok(Json(DoctorReport { checks }));
    };
    let Some(lm) = cfg.machine.local_models.get(model_ref) else {
        checks.push(DoctorCheck {
            name: "model.config".into(),
            status: CheckStatus::Fail,
            detail: format!("local model `{model_ref}` is not defined"),
            remedy: Some("Define [local_models.<ref>] in machine.toml".into()),
        });
        return Ok(Json(DoctorReport { checks }));
    };
    checks.push(DoctorCheck {
        name: "model.local_only".into(),
        status: if lm.local_inference_only {
            CheckStatus::Ok
        } else {
            CheckStatus::Warn
        },
        detail: format!(
            "local_inference_only={} max_concurrent={} endpoint={}",
            lm.local_inference_only, lm.max_concurrent, lm.endpoint
        ),
        remedy: None,
    });
    let expected_tag = lm.model.clone();
    let endpoint = lm.endpoint.clone();
    let executable = binding
        .executable
        .clone()
        .unwrap_or_else(|| PathBuf::from("/usr/bin/false"));
    let model_ref = model_ref.clone();
    drop(cfg);

    if let Some(adapter) = state.adapters.read().await.get(profile.harness) {
        let probe_dir = state.state_dir.join("probes");
        let _ = tokio::fs::create_dir_all(&probe_dir).await;
        let launcher = DirectProbeLauncher::new(probe_dir.clone());
        let workspace = Workspace {
            id: rookery_core::ids::WorkspaceId::new(),
            run_id: RunId::new(),
            worker_id: WorkerId::new(),
            runtime: profile.runtime.clone(),
            kind: RuntimeKind::Native,
            root: probe_dir.clone(),
            branch: None,
            base_commit: CommitSha::new("0000000000000000000000000000000000000000").expect("sha"),
            temp_dir: probe_dir.clone(),
            config_dir: probe_dir,
            read_only: true,
            created_at: state.clock.now(),
        };
        let assignment = WorkerAssignment {
            run_id: workspace.run_id,
            worker_id: workspace.worker_id,
            task_id: None,
            role: RoleName::new("doctor").expect("valid"),
            role_kind: RoleKind::Reviewer,
            profile: profile.name.clone(),
            provider: ProviderKind::Local,
            harness: profile.harness,
            route: RouteId::new("doctor-route").expect("valid"),
            model: ModelSelector::Local { model_ref },
            account_ref: None,
            local_endpoint: Some(endpoint),
            executable,
            workspace,
            permission_mode: PermissionMode::ReadOnly,
            mcp: None,
            env: Default::default(),
            account_proxy: None,
        };
        match adapter.discover_models(&launcher, &assignment).await {
            Ok(models) => {
                let found = models.iter().any(|m| m.model_id == expected_tag);
                checks.push(DoctorCheck {
                    name: "model.endpoint".into(),
                    status: if found {
                        CheckStatus::Ok
                    } else {
                        CheckStatus::Fail
                    },
                    detail: if found {
                        format!("model `{expected_tag}` advertised by local backend")
                    } else {
                        format!(
                            "local backend reachable ({} model(s)) but `{expected_tag}` is not listed",
                            models.len()
                        )
                    },
                    remedy: if found {
                        None
                    } else {
                        Some(format!("Pull `{expected_tag}` on the local backend"))
                    },
                });
            }
            Err(e) => {
                checks.push(DoctorCheck {
                    name: "model.endpoint".into(),
                    status: CheckStatus::Fail,
                    detail: redact(&e.to_string()).into_owned(),
                    remedy: Some("Start the private local inference server and retry".into()),
                });
            }
        }
    }

    Ok(Json(DoctorReport { checks }))
}

// ---- Catalog ---------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
struct CatalogQuery {
    purpose: Option<String>,
}

async fn list_catalog_routes(
    State(state): State<DaemonState>,
    ApiQuery(query): ApiQuery<CatalogQuery>,
) -> Result<Json<RouteList>, ServerError> {
    let cfg = state.config.read().await;
    let now = state.clock.now();
    let mut routes = Vec::new();
    for id in cfg.machine.model_routes.keys() {
        let verification = cfg.route_verification(id);
        if let Some(mut entry) = cfg.machine.route_entry(id, verification) {
            if let Some(status) = cfg.route_statuses.get(id) {
                entry.measured = Some(status.quality.clone());
                entry.cost.quota = status.quota.clone();
            }
            if query.purpose.as_deref() == Some("cybersecurity") {
                let has_evidence = cfg
                    .security_evidence
                    .iter()
                    .any(|e| e.qualifies(&entry, now));
                let defensive_capable = entry.capabilities.contains(&ModelCapability::Review)
                    || entry.capabilities.contains(&ModelCapability::Read);
                if !has_evidence && !(entry.verification.is_verified() && defensive_capable) {
                    continue;
                }
            }
            routes.push(entry);
        }
    }
    Ok(Json(RouteList { routes }))
}

async fn show_catalog_route(
    State(state): State<DaemonState>,
    ApiPath(route_id): ApiPath<RouteId>,
) -> Result<Json<RouteEntry>, ServerError> {
    let cfg = state.config.read().await;
    let verification = cfg.route_verification(&route_id);
    let mut entry = cfg
        .machine
        .route_entry(&route_id, verification)
        .ok_or_else(|| ServerError::not_found(format!("route `{route_id}` not found")))?;
    if let Some(status) = cfg.route_statuses.get(&route_id) {
        entry.measured = Some(status.quality.clone());
        entry.cost.quota = status.quota.clone();
    }
    Ok(Json(entry))
}

async fn verify_catalog_route(
    State(state): State<DaemonState>,
    ApiPath(route_id): ApiPath<RouteId>,
    ApiQuery(query): ApiQuery<VerificationQuery>,
) -> Result<Json<VerifyRouteResponse>, ServerError> {
    let (profile_name, digest) = {
        let cfg = state.config.read().await;
        let route = cfg
            .machine
            .model_routes
            .get(&route_id)
            .ok_or_else(|| ServerError::not_found(format!("route `{route_id}` not found")))?;
        let digest = binding_digest(&cfg.machine, &route_id)
            .ok_or_else(|| ServerError::invalid_config("route binding incomplete"))?;
        (route.profile.clone(), digest)
    };
    let profile = state.store.get_profile(&profile_name).await?;
    let now = state.clock.now();

    let status = match probe_profile_binding(&state, &profile, query.attest_calibration).await {
        Ok((evidence, _)) => {
            let verification = VerificationStatus::Verified { at: now, evidence };
            let route_status = RouteStatus {
                binding: digest,
                verification: verification.clone(),
                ready: true,
                quality: rookery_core::domain::catalog::MeasuredQuality {
                    samples: 1,
                    success_permille: 1000,
                    tool_reliability_permille: 1000,
                    last_validated: now,
                },
                latency_ms: None,
                pressure_permille: 0,
                quota: None,
            };
            state.set_route_status(route_id.clone(), route_status).await;
            verification
        }
        Err(reason) => {
            state.config.write().await.route_statuses.remove(&route_id);
            VerificationStatus::Failed {
                at: now,
                reason: redact(&reason).into_owned(),
            }
        }
    };

    Ok(Json(VerifyRouteResponse {
        route: route_id,
        status,
    }))
}

async fn discover_catalog(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<DiscoverRequest>,
) -> Result<Json<DiscoverResponse>, ServerError> {
    let profile = state.store.get_profile(&req.profile).await?;
    let now = state.clock.now();
    let cfg = state.config.read().await;
    let binding = cfg.machine.bindings.get(&req.profile).ok_or_else(|| {
        ServerError::not_found(format!("binding for profile `{}` not found", req.profile))
    })?;
    let local_endpoint = binding
        .model_ref
        .as_ref()
        .and_then(|m| cfg.machine.local_models.get(m))
        .map(|lm| lm.endpoint.clone());
    let model = match &binding.model_ref {
        Some(m) => ModelSelector::Local {
            model_ref: m.clone(),
        },
        None => ModelSelector::Provider {
            model_id: "default".into(),
        },
    };
    let executable = binding
        .executable
        .clone()
        .unwrap_or_else(|| PathBuf::from("/usr/bin/false"));
    drop(cfg);

    let adapter = state
        .adapters
        .read()
        .await
        .get(profile.harness)
        .ok_or_else(|| {
            ServerError::dependency_unavailable(format!("no adapter for {}", profile.harness))
        })?;
    let probe_dir = state.state_dir.join("probes");
    let _ = tokio::fs::create_dir_all(&probe_dir).await;
    let launcher = DirectProbeLauncher::new(probe_dir.clone());
    let workspace = Workspace {
        id: rookery_core::ids::WorkspaceId::new(),
        run_id: RunId::new(),
        worker_id: WorkerId::new(),
        runtime: profile.runtime.clone(),
        kind: RuntimeKind::Native,
        root: probe_dir.clone(),
        branch: None,
        base_commit: CommitSha::new("0000000000000000000000000000000000000000").expect("sha"),
        temp_dir: probe_dir.clone(),
        config_dir: probe_dir,
        read_only: true,
        created_at: now,
    };
    let assignment = WorkerAssignment {
        run_id: workspace.run_id,
        worker_id: workspace.worker_id,
        task_id: None,
        role: RoleName::new("discover").expect("valid"),
        role_kind: RoleKind::Reviewer,
        profile: profile.name.clone(),
        provider: profile.provider,
        harness: profile.harness,
        route: RouteId::new("discover-route").expect("valid"),
        model,
        account_ref: profile.account_ref.clone(),
        local_endpoint,
        executable,
        workspace,
        permission_mode: PermissionMode::ReadOnly,
        mcp: None,
        env: Default::default(),
        account_proxy: None,
    };

    let models = match adapter.discover_models(&launcher, &assignment).await {
        Ok(list) => list,
        Err(e) if e.class == FailureClass::UnsupportedCapability => vec![DiscoveredModel {
            model_id: format!("{}:unlisted", profile.harness),
            source: "adapter:unsupported".into(),
            access: ModelAccess::NotListable,
            billing_mode: if profile.provider == ProviderKind::Local {
                BillingMode::Local
            } else {
                BillingMode::Subscription
            },
            context_limit: None,
            observed_at: now,
        }],
        Err(e) => return Err(ServerError::from(e)),
    };

    Ok(Json(DiscoverResponse {
        profile: req.profile,
        models,
    }))
}

// ---- Security Scopes -------------------------------------------------------

async fn create_scope(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<CreateScopeRequest>,
) -> Result<Json<ScopeView>, ServerError> {
    let now = state.clock.now();
    let scope_record = if let Some(existing_id) = req.revise {
        let store_dyn: Arc<dyn Store> = state.store.clone();
        let mut scope = Scope::restore(store_dyn.as_ref(), existing_id, now)
            .await
            .map_err(ServerError::bad_request)?;
        scope
            .revise(req.document, now)
            .map_err(ServerError::bad_request)?;
        let record = scope.show().clone();
        state.store.insert_scope_revision(&record).await?;
        state
            .store
            .invalidate_scope_approvals(record.id, &record.digest, now)
            .await?;
        // Pause any affected cybersecurity runs whose scope just changed.
        state.scheduler.on_scope_changed(record.id).await?;
        record
    } else {
        let scope = Scope::create(req.document, now).map_err(ServerError::bad_request)?;
        let record = scope.show().clone();
        state.store.insert_scope_revision(&record).await?;
        record
    };

    Ok(Json(ScopeView {
        scope: scope_record,
        approval: None,
    }))
}

#[derive(Debug, Default, Deserialize)]
struct ScopeQuery {
    revision: Option<RevisionNumber>,
}

async fn show_scope(
    State(state): State<DaemonState>,
    ApiPath(scope_id): ApiPath<ScopeId>,
    ApiQuery(query): ApiQuery<ScopeQuery>,
) -> Result<Json<ScopeView>, ServerError> {
    let scope = state.store.get_scope(scope_id, query.revision).await?;
    let approvals = state.store.list_approvals(None, None).await?;
    let approval = approvals.into_iter().rev().find(|a| {
        matches!(
            &a.subject,
            ApprovalSubject::ScopeRevision {
                scope_id: sid,
                revision,
                ..
            } if *sid == scope.id && *revision == scope.revision
        )
    });
    Ok(Json(ScopeView { scope, approval }))
}

async fn approve_scope(
    State(state): State<DaemonState>,
    ApiPath(scope_id): ApiPath<ScopeId>,
    ApiJson(req): ApiJson<ApproveScopeRequest>,
) -> Result<Json<ScopeView>, ServerError> {
    let now = state.clock.now();
    let store_dyn: Arc<dyn Store> = state.store.clone();
    let mut scope = Scope::restore(store_dyn.as_ref(), scope_id, now)
        .await
        .map_err(ServerError::conflict)?;
    if scope.show().revision != req.revision {
        return Err(ServerError::conflict(format!(
            "cannot approve stale scope revision {}; current revision is {}",
            req.revision,
            scope.show().revision
        )));
    }
    let record = scope.show().clone();
    let pending = Approval {
        id: ApprovalId::new(),
        run_id: None,
        subject: ApprovalSubject::ScopeRevision {
            scope_id: record.id,
            revision: record.revision,
            digest: record.digest.clone(),
        },
        state: ApprovalState::Pending,
        requested_at: now,
        resolved_by: None,
        resolved_at: None,
        reason: None,
    };
    let granted_preview = Approval {
        state: ApprovalState::Granted,
        resolved_by: Some(Actor::Operator),
        resolved_at: Some(now),
        reason: Some("operator approved scope revision".into()),
        ..pending.clone()
    };
    scope
        .approve(&granted_preview, now)
        .map_err(ServerError::conflict)?;

    state.store.insert_approval(&pending).await?;
    let approval = state
        .store
        .resolve_approval(
            pending.id,
            ApprovalState::Granted,
            &Actor::Operator,
            Some("operator approved scope revision"),
            now,
        )
        .await?;
    let updated = state
        .store
        .transition_scope(
            record.id,
            record.revision,
            ScopeState::Draft,
            ScopeState::Approved,
        )
        .await?;
    state
        .events
        .emit(
            None,
            Actor::Operator,
            EventKind::ApprovalResolved {
                approval_id: approval.id,
                state: ApprovalState::Granted,
            },
        )
        .await?;

    Ok(Json(ScopeView {
        scope: updated,
        approval: Some(approval),
    }))
}

async fn revoke_scope(
    State(state): State<DaemonState>,
    ApiPath(scope_id): ApiPath<ScopeId>,
) -> Result<Json<ScopeView>, ServerError> {
    let now = state.clock.now();
    let store_dyn: Arc<dyn Store> = state.store.clone();
    let mut scope = Scope::restore(store_dyn.as_ref(), scope_id, now)
        .await
        .map_err(ServerError::conflict)?;
    let revision = scope.show().revision;
    scope.revoke().map_err(ServerError::conflict)?;
    let updated = state
        .store
        .transition_scope(
            scope_id,
            revision,
            ScopeState::Approved,
            ScopeState::Revoked,
        )
        .await?;

    // Revoke matching granted approval records.
    let approvals = state
        .store
        .list_approvals(Some(ApprovalState::Granted), None)
        .await?;
    let mut revoked_approval = None;
    for a in approvals {
        if matches!(
            &a.subject,
            ApprovalSubject::ScopeRevision {
                scope_id: sid,
                revision: rev,
                ..
            } if *sid == scope_id && *rev == revision
        ) {
            if let Ok(revoked) = state
                .store
                .resolve_approval(
                    a.id,
                    ApprovalState::Revoked,
                    &Actor::Operator,
                    Some("scope revoked by operator"),
                    now,
                )
                .await
            {
                let _ = state
                    .events
                    .emit(
                        None,
                        Actor::Operator,
                        EventKind::ApprovalResolved {
                            approval_id: revoked.id,
                            state: ApprovalState::Revoked,
                        },
                    )
                    .await;
                revoked_approval = Some(revoked);
            }
        }
    }

    // Pause affected cybersecurity runs and stop affected workers immediately.
    state.scheduler.on_scope_changed(scope_id).await?;

    Ok(Json(ScopeView {
        scope: updated,
        approval: revoked_approval,
    }))
}

// ---- Runs ------------------------------------------------------------------

async fn list_runs(
    State(state): State<DaemonState>,
    ApiQuery(query): ApiQuery<RunListQuery>,
) -> Result<Json<RunList>, ServerError> {
    let filter = RunFilter {
        project: query.project,
        states: query.state.into_iter().collect(),
        limit: query.limit,
    };
    let runs = state.store.list_runs(&filter).await?;
    Ok(Json(RunList { runs }))
}

async fn create_run(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<CreateRunRequest>,
) -> Result<Json<CreateRunResponse>, ServerError> {
    let now = state.clock.now();
    let goal = planning::goal(req.goal.as_deref(), req.dry_run, req.plan_id)
        .map_err(ServerError::bad_request)?;

    let (policy, team_name) = resolve_run_policy(&state, &req).await?;

    // Validate cybersecurity mode & approved unexpired scope.
    let scope_ref = match req.mode {
        RunMode::Standard => None,
        RunMode::Cybersecurity => {
            let Some(scope_id) = req.scope else {
                let decision = {
                    let cfg = state.config.read().await;
                    PolicyEngine::new(&policy, &cfg.machine).check_run_mode(req.mode, false)
                };
                if let PolicyDecision::Deny(reason) = decision {
                    return Err(ServerError::policy_denied(reason));
                }
                return Err(ServerError::forbidden("cybersecurity scope required"));
            };
            let store_dyn: Arc<dyn Store> = state.store.clone();
            let scope = Scope::restore(store_dyn.as_ref(), scope_id, now)
                .await
                .map_err(ServerError::forbidden)?;
            let record = scope.show();
            if record.document.project != req.project || !record.is_active_at(now) {
                return Err(ServerError::forbidden(
                    "security scope is not approved, expired, or belongs to a different project",
                ));
            }
            let decision = {
                let cfg = state.config.read().await;
                PolicyEngine::new(&policy, &cfg.machine).check_run_mode(req.mode, true)
            };
            if let PolicyDecision::Deny(reason) = decision {
                return Err(ServerError::policy_denied(reason));
            }
            Some(ScopeRef {
                scope_id: record.id,
                revision: record.revision,
            })
        }
    };

    // Plan review override cannot weaken trusted policy.
    let effective_plan_review = match (policy.plan_review.mode, req.plan_review) {
        (PlanReviewMode::On, Some(PlanReviewMode::Off | PlanReviewMode::Auto)) => {
            return Err(ServerError::forbidden(
                "cannot weaken mandatory plan review mode `on` via per-run flag",
            ));
        }
        (PlanReviewMode::Auto, Some(PlanReviewMode::Off)) => {
            return Err(ServerError::forbidden(
                "cannot disable `auto` plan review via per-run flag",
            ));
        }
        (_, Some(override_mode)) => override_mode,
        (base, None) => base,
    };

    // Resolve repository & base commit if configured.
    let repo_path = policy.limits.repository.clone();
    let base_commit = match &repo_path {
        Some(path) => resolve_git_head(path).await,
        None => None,
    };

    if req.dry_run {
        let report = build_dry_run_report(&state, &policy, repo_path.as_deref(), base_commit).await;
        return Ok(Json(CreateRunResponse::DryRun {
            report: Box::new(report),
        }));
    }

    let (plan_id, initial_state) = if let Some(plan_id) = req.plan_id {
        let plan = state.store.get_plan(plan_id).await?;
        if plan.project != req.project || plan.team != team_name {
            return Err(ServerError::forbidden(
                "plan belongs to a different project or team",
            ));
        }
        if !plan.state.permits_writers() {
            return Err(ServerError::approval_required(
                "approve the current plan revision before starting a run",
            ));
        }
        let rev = state
            .store
            .get_revision(plan_id, plan.current_revision)
            .await?;
        if rev.basis.policy_version != policy.version
            || rev.basis.scope != scope_ref
            || rev.basis.base_commit != base_commit
            || rev.basis.review_mode != effective_plan_review
        {
            return Err(ServerError::conflict(
                "plan basis changed, submit a fresh revision",
            ));
        }
        (Some(plan_id), RunState::Running)
    } else if effective_plan_review != PlanReviewMode::Off {
        let mut planning_policy = policy.clone();
        planning_policy.plan_review.mode = effective_plan_review;
        let plan = register_plan(&state, &planning_policy, Vec::new()).await?;
        (Some(plan.id), RunState::Planning)
    } else {
        (None, RunState::Running)
    };

    let run = Run {
        id: RunId::new(),
        project: req.project.clone(),
        team: team_name,
        mode: req.mode,
        goal,
        plan_id,
        plan_review: effective_plan_review,
        scope: scope_ref,
        base_commit,
        state: RunState::Pending,
        created_at: now,
        updated_at: now,
        coordinator_generation: 0,
        lead_ack: None,
        // A run is created to execute: once its plan is approved (ruling R26).
        execute_on_approval: true,
        deadline_extension_minutes: 0,
    };

    state.store.insert_run(&run).await?;
    state
        .events
        .emit(
            Some(run.id),
            Actor::Operator,
            EventKind::RunCreated {
                project: run.project.clone(),
                team: run.team.clone(),
            },
        )
        .await?;

    let updated = state
        .scheduler
        .start_run(run, policy, initial_state)
        .await?;

    if let (RunState::Planning, Some(id)) = (initial_state, plan_id) {
        start_planning(&state, id, updated.id, true).await?;
    }
    Ok(Json(CreateRunResponse::Created { run: updated }))
}

async fn resolve_run_policy(
    state: &DaemonState,
    req: &CreateRunRequest,
) -> Result<(EffectivePolicy, TeamName), ServerError> {
    let cfg = state.config.read().await;
    if let Some(team) = &req.team {
        let policy = cfg.authorize_team(&req.project, team)?;
        return Ok((policy, team.clone()));
    }
    if let Some(profile) = &req.profile {
        // Synthesize a temporary single-profile team authorized strictly
        // against the project's machine policy.
        let mut manifest = cfg.manifest.clone();
        let synthetic_team = TeamName::new("single-profile").expect("valid team name");
        let role_name = RoleName::new("worker").expect("valid role name");
        let mut roles = std::collections::BTreeMap::new();
        roles.insert(
            role_name,
            rookery_core::config::RoleSpec {
                role: RoleKind::Developer,
                profile: Some(profile.clone()),
                routing: rookery_core::config::RoleRouting::Fixed,
                route: None,
                candidate_routes: Vec::new(),
            },
        );
        manifest.teams.insert(
            synthetic_team.clone(),
            rookery_core::config::TeamPreset {
                description: Some("single-profile run".into()),
                roles,
                routing: None,
                plan_review: None,
                security: None,
                efficiency: None,
            },
        );
        let policy =
            rookery_core::config::authorize(&manifest, &cfg.machine, &req.project, &synthetic_team)
                .map_err(ServerError::from)?;
        return Ok((policy, synthetic_team));
    }
    Err(ServerError::bad_request(
        "either `team` or `profile` must be provided",
    ))
}

async fn build_dry_run_report(
    state: &DaemonState,
    policy: &EffectivePolicy,
    repo_path: Option<&Path>,
    base_commit: Option<CommitSha>,
) -> DryRunReport {
    let cfg = state.config.read().await;
    let mut roles = Vec::new();
    let mut warnings = Vec::new();

    for (role_name, resolved) in &policy.roles {
        match &resolved.selection {
            RouteSelection::Fixed { profile, route } => {
                let binding = cfg.machine.bindings.get(profile);
                if !cfg.route_verification(route).is_verified() {
                    warnings.push(format!(
                        "route `{route}` for role `{role_name}` is unverified"
                    ));
                }
                roles.push(DryRunRole {
                    role: role_name.to_string(),
                    profile: Some(profile.clone()),
                    provider: binding.map(|b| b.provider),
                    harness: binding.map(|b| b.harness),
                    runtime: binding.map(|b| b.runtime.clone()),
                    routes: vec![route.clone()],
                });
            }
            RouteSelection::Auto { candidates } => {
                for r in candidates {
                    if !cfg.route_verification(r).is_verified() {
                        warnings.push(format!(
                            "candidate route `{r}` for role `{role_name}` is unverified"
                        ));
                    }
                }
                roles.push(DryRunRole {
                    role: role_name.to_string(),
                    profile: None,
                    provider: None,
                    harness: None,
                    runtime: None,
                    routes: candidates.clone(),
                });
            }
        }
    }

    let preflight = dry_run_preflight(state, policy, &cfg.machine).await;
    let headroom = crate::operator_ops::headroom(state, &cfg.machine, policy);

    DryRunReport {
        policy: policy.clone(),
        roles,
        base_commit,
        repository: repo_path.map(|p| p.display().to_string()),
        warnings,
        preflight: Some(preflight),
        headroom,
    }
}

/// Preflight inputs for a dry run (spec 8.1): roles and their routes' billing
/// from trusted config, and per-turn usage measured on this project and
/// team's earlier runs. Store reads only: no inference, discovery or probing.
async fn dry_run_preflight(
    state: &DaemonState,
    policy: &EffectivePolicy,
    machine: &rookery_core::config::MachineConfig,
) -> Preflight {
    let route_billing = |routes: &[RouteId]| {
        let configs: Option<Vec<_>> = routes.iter().map(|r| machine.model_routes.get(r)).collect();
        let Some(first) = configs.as_ref().and_then(|c| c.first().copied()) else {
            return (None, None);
        };
        let all = configs.unwrap_or_default();
        // Candidates that disagree leave billing or price unknown.
        let billing = all
            .iter()
            .all(|c| c.billing_mode == first.billing_mode)
            .then_some(first.billing_mode);
        let price = all
            .iter()
            .all(|c| c.api_price == first.api_price)
            .then(|| first.api_price.clone())
            .flatten();
        (billing, price)
    };
    let roles = policy
        .roles
        .iter()
        .map(|(name, resolved)| {
            let (billing, price) = match &resolved.selection {
                RouteSelection::Fixed { route, .. } => route_billing(std::slice::from_ref(route)),
                RouteSelection::Auto { candidates } => route_billing(candidates),
            };
            PreflightRole {
                role: name.clone(),
                // Required reviews stay mandatory (spec 8.2); no role of a
                // preset is optional work by itself.
                optional: false,
                billing,
                price,
            }
        })
        .collect();
    let mut prior_turns = Vec::new();
    let runs = state
        .store
        .list_runs(&RunFilter {
            project: Some(policy.project.clone()),
            states: Vec::new(),
            limit: Some(20),
        })
        .await
        .unwrap_or_default();
    for run in runs.iter().filter(|r| r.team == policy.team) {
        for u in state.store.list_usage(run.id).await.unwrap_or_default() {
            if !u.plan_review
                && !u.cumulative
                && (u.input_tokens.is_some() || u.output_tokens.is_some())
            {
                prior_turns.push(UsageVector::from_record(&u));
            }
        }
    }
    let resilience = policy.limits.resilience.as_ref().filter(|r| r.enabled);
    preflight(&PreflightInputs {
        roles,
        include_optional: false,
        context_tokens: None,
        prior_turns,
        turns: (1, 3),
        likely_retries: policy.limits.max_restarts_per_worker,
        recovery_turns: resilience.map_or(0, |r| r.max_failovers_per_task),
    })
}

async fn get_run(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
) -> Result<Json<RunStatus>, ServerError> {
    let run = state.store.get_run(run_id).await?;
    let tasks = state.store.list_tasks(run_id).await?;
    let workers = state.store.list_workers(run_id).await?;
    let pending_approvals = state
        .store
        .list_approvals(Some(ApprovalState::Pending), Some(run_id))
        .await?;
    let open_questions = if let Some(plan_id) = run.plan_id {
        state.store.list_questions(plan_id, true).await?
    } else {
        Vec::new()
    };
    Ok(Json(RunStatus {
        run,
        tasks,
        workers,
        pending_approvals,
        open_questions,
    }))
}

async fn run_logs(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
    ApiQuery(query): ApiQuery<LogsQuery>,
) -> Result<Json<LogsResponse>, ServerError> {
    // Ensure run exists.
    let _ = state.store.get_run(run_id).await?;
    let after = query.after.unwrap_or(0);
    let limit = query.limit.unwrap_or(200).min(1000);
    let raw = state.store.read_events(after, Some(run_id), limit).await?;
    let next_after = raw.last().map(|e| e.sequence).unwrap_or(after);
    let events = raw
        .into_iter()
        .filter(|e| event_matches_agent(e, query.agent))
        .collect();
    Ok(Json(LogsResponse { events, next_after }))
}

async fn pause_run(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
) -> Result<Json<RunControlResponse>, ServerError> {
    let run = state.scheduler.pause_run(run_id).await?;
    Ok(Json(RunControlResponse {
        run,
        message: "run paused; active workers suspended and new dispatch halted".into(),
    }))
}

async fn resume_run(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
) -> Result<Json<RunControlResponse>, ServerError> {
    let run = state.scheduler.resume_run(run_id).await?;
    Ok(Json(RunControlResponse {
        run,
        message: "run resumed; workers reconciled and scheduling active".into(),
    }))
}

async fn stop_run(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
    ApiJson(req): ApiJson<rookery_core::api::operator::StopRunRequest>,
) -> Result<Json<RunControlResponse>, ServerError> {
    let (run, message) = state.scheduler.stop_run(run_id, req.mode).await?;
    Ok(Json(RunControlResponse { run, message }))
}

async fn cleanup_run(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
) -> Result<Json<CleanupResponse>, ServerError> {
    let resp = state.scheduler.cleanup_run(run_id).await?;
    Ok(Json(resp))
}

async fn run_usage(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
    ApiQuery(query): ApiQuery<UsageQuery>,
) -> Result<Json<RunUsage>, ServerError> {
    let _ = state.store.get_run(run_id).await?;
    let records = state.store.list_usage(run_id).await?;
    let reservations = state.store.list_reservations(run_id, None).await?;
    let breakdown = match query.by {
        Some(by) => crate::operator_ops::usage_breakdown(&state, run_id, &records, by).await,
        None => Vec::new(),
    };
    Ok(Json(RunUsage {
        run_id,
        records,
        reservations,
        by: query.by,
        breakdown,
    }))
}

// ---- Resilience operator surfaces (Task 12) ---------------------------------

async fn routes_health(State(state): State<DaemonState>) -> Json<RoutesHealth> {
    Json(crate::operator_ops::routes_health(&state).await)
}

async fn list_pools(State(state): State<DaemonState>) -> Json<PoolList> {
    Json(crate::operator_ops::pools(&state).await)
}

async fn run_recovery(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
) -> Result<Json<RunRecovery>, ServerError> {
    Ok(Json(
        crate::operator_ops::run_recovery(&state, run_id).await?,
    ))
}

/// The task, checked to belong to `run_id`.
async fn run_task(
    state: &DaemonState,
    run_id: RunId,
    task_id: TaskId,
) -> Result<rookery_core::domain::task::Task, ServerError> {
    let task = state.store.get_task(task_id).await?;
    if task.run_id != run_id {
        return Err(ServerError::not_found(format!(
            "task `{task_id}` does not belong to run `{run_id}`"
        )));
    }
    Ok(task)
}

async fn resume_recovery(
    State(state): State<DaemonState>,
    ApiPath((run_id, task_id)): ApiPath<(RunId, TaskId)>,
    ApiJson(req): ApiJson<ResumeRecoveryRequest>,
) -> Result<Json<RecoveryActionResponse>, ServerError> {
    run_task(&state, run_id, task_id).await?;
    use crate::recovery::ResumeWork;
    let work = match (req.continue_in_place, req.discard_work) {
        (true, true) => {
            return Err(ServerError::bad_request(
                "`continue_in_place` and `discard_work` are mutually exclusive",
            ))
        }
        (true, false) => ResumeWork::ContinueInPlace,
        (false, true) => ResumeWork::DiscardWork,
        (false, false) => ResumeWork::Checkpoint,
    };
    let outcome = state
        .scheduler
        .recovery_driver()
        .operator_resume(task_id, req.extend_minutes, work)
        .await?;
    Ok(Json(crate::operator_ops::operator_response(outcome)))
}

async fn simulate_recovery(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<SimulateRecoveryRequest>,
) -> Result<Json<SimulateRecoveryResponse>, ServerError> {
    Ok(Json(crate::operator_ops::simulate(&state, &req).await?))
}

/// Operator lead replacement (carry 2): fenced on the coordinator
/// generation the operator saw.
async fn replace_lead(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
    ApiJson(req): ApiJson<rookery_core::api::operator::ReplaceLeadRequest>,
) -> Result<Json<RecoveryActionResponse>, ServerError> {
    let outcome = state
        .scheduler
        .recovery_driver()
        .operator_replace_lead(run_id, req.expected_generation)
        .await?;
    Ok(Json(crate::operator_ops::operator_response(outcome)))
}

/// Operator code-reviewer replacement (carry 2): review gate epoch and the
/// independent-reviewer exclusions, like the automatic path.
async fn replace_reviewer(
    State(state): State<DaemonState>,
    ApiPath((run_id, task_id)): ApiPath<(RunId, TaskId)>,
    ApiJson(req): ApiJson<rookery_core::api::operator::ReplaceReviewerRequest>,
) -> Result<Json<RecoveryActionResponse>, ServerError> {
    run_task(&state, run_id, task_id).await?;
    let outcome = state
        .scheduler
        .recovery_driver()
        .operator_replace_code_reviewer(task_id, req.commit)
        .await?;
    Ok(Json(crate::operator_ops::action_response(outcome)))
}

/// Operator plan-reviewer replacement (carry 2): only at the current
/// revision.
async fn replace_plan_reviewer(
    State(state): State<DaemonState>,
    ApiPath(plan_id): ApiPath<rookery_core::ids::PlanId>,
    ApiJson(req): ApiJson<rookery_core::api::operator::ReplacePlanReviewerRequest>,
) -> Result<Json<RecoveryActionResponse>, ServerError> {
    let outcome = state
        .scheduler
        .recovery_driver()
        .replace_reviewer(
            crate::recovery::ReviewTarget::Plan(plan_id),
            crate::recovery::ReviewVersion::Revision(req.revision),
        )
        .await?;
    Ok(Json(crate::operator_ops::action_response(outcome)))
}

/// Operator waiver of one acceptance criterion (ruling R36): recorded with
/// its reason, shown as "waived by operator", never "passed".
async fn waive_criterion(
    State(state): State<DaemonState>,
    ApiPath((task_id, criterion)): ApiPath<(TaskId, rookery_core::ids::CriterionId)>,
    ApiJson(req): ApiJson<rookery_core::api::operator::WaiveCriterionRequest>,
) -> Result<Json<rookery_core::api::operator::TaskActionResponse>, ServerError> {
    let (task, message) = state
        .scheduler
        .operator_waive_criterion(task_id, &criterion, &req.reason)
        .await?;
    Ok(Json(rookery_core::api::operator::TaskActionResponse {
        task,
        message,
    }))
}

/// Operator recheck of a task's criteria ledger (ruling R36).
async fn recheck_criteria(
    State(state): State<DaemonState>,
    ApiPath(task_id): ApiPath<TaskId>,
) -> Result<Json<rookery_core::api::operator::TaskActionResponse>, ServerError> {
    let (task, message) = state.scheduler.operator_recheck(task_id).await?;
    Ok(Json(rookery_core::api::operator::TaskActionResponse {
        task,
        message,
    }))
}

/// Operator resume of a parked task (ruling R36).
async fn resume_task(
    State(state): State<DaemonState>,
    ApiPath(task_id): ApiPath<TaskId>,
) -> Result<Json<rookery_core::api::operator::TaskActionResponse>, ServerError> {
    let (task, message) = state.scheduler.operator_task_resume(task_id).await?;
    Ok(Json(rookery_core::api::operator::TaskActionResponse {
        task,
        message,
    }))
}

async fn run_decisions(
    State(state): State<DaemonState>,
    ApiPath(run_id): ApiPath<RunId>,
) -> Result<Json<DecisionList>, ServerError> {
    let run = state.store.get_run(run_id).await?;
    let mut decisions = state.store.list_decisions(Some(run_id), None).await?;
    if let Some(plan_id) = run.plan_id {
        let plan_decisions = state.store.list_decisions(None, Some(plan_id)).await?;
        for d in plan_decisions {
            if !decisions.iter().any(|existing| existing.id == d.id) {
                decisions.push(d);
            }
        }
    }
    Ok(Json(DecisionList { decisions }))
}

async fn send_operator_message(
    State(state): State<DaemonState>,
    ApiPath((run_id, agent_id)): ApiPath<(RunId, WorkerId)>,
    ApiJson(req): ApiJson<OperatorMessageRequest>,
) -> Result<Json<MessageAccepted>, ServerError> {
    let worker = state.store.get_worker(agent_id).await?;
    if worker.run_id != run_id {
        return Err(ServerError::not_found(format!(
            "worker `{agent_id}` does not belong to run `{run_id}`"
        )));
    }
    let key = req
        .idempotency_key
        .unwrap_or_else(|| IdempotencyKey(format!("op-{}", uuid::Uuid::new_v4().simple())));
    let msg = NewMessage {
        run_id,
        sender: Actor::Operator,
        recipient: agent_id,
        task_id: worker.task_id,
        correlation_id: req.correlation_id,
        idempotency_key: key,
        kind: MessageKind::Operator,
        body: redact(&req.body).into_owned(),
    };
    msg.validate().map_err(ServerError::bad_request)?;
    let (stored, inserted) = state.store.enqueue_message(&msg, state.clock.now()).await?;
    if inserted {
        state
            .events
            .emit(
                Some(run_id),
                Actor::Operator,
                EventKind::MessageQueued {
                    message_id: stored.id,
                    sender: Actor::Operator,
                    recipient: agent_id,
                },
            )
            .await?;
        state.scheduler.wake_worker(agent_id).await;
    }
    Ok(Json(MessageAccepted {
        message_id: stored.id,
        state: stored.state,
        inserted,
    }))
}

async fn attach_agent(
    State(state): State<DaemonState>,
    ApiPath((run_id, agent_id)): ApiPath<(RunId, WorkerId)>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    let worker = state.store.get_worker(agent_id).await?;
    if worker.run_id != run_id {
        return Err(ServerError::not_found(format!(
            "worker `{agent_id}` does not belong to run `{run_id}`"
        )));
    }
    let last_id = EventBus::parse_last_event_id(&headers);
    let sse = state
        .events
        .sse_stream(
            last_id,
            Some(run_id),
            Some(agent_id),
            state.shutdown_tx.subscribe(),
        )
        .await?;
    Ok(sse.into_response())
}

async fn task_routing(
    State(state): State<DaemonState>,
    ApiPath((run_id, task_id)): ApiPath<(RunId, TaskId)>,
) -> Result<Json<RoutingExplanation>, ServerError> {
    let task = state.store.get_task(task_id).await?;
    if task.run_id != run_id {
        return Err(ServerError::not_found(format!(
            "task `{task_id}` does not belong to run `{run_id}`"
        )));
    }
    let decisions = state.store.list_route_decisions(run_id, task_id).await?;
    Ok(Json(RoutingExplanation { task_id, decisions }))
}

// ---- Routing simulation ----------------------------------------------------

async fn simulate_routing(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<SimulateRoutingRequest>,
) -> Result<Json<SimulateRoutingResponse>, ServerError> {
    let cfg = state.config.read().await;
    let policy = cfg.authorize_team(&req.project, &req.team)?;
    let role = policy
        .roles
        .iter()
        .find(|(_, r)| r.kind.is_writer())
        .or_else(|| policy.roles.iter().next())
        .map(|(name, _)| name.clone())
        .ok_or_else(|| ServerError::invalid_config("team defines no roles"))?;

    let snapshot = Snapshot {
        status: cfg.route_statuses.clone(),
        held: Vec::new(),
        spent: 0,
        overrun: false,
        weights: Default::default(),
    };
    let router = TaskRouter::new(&cfg.machine, &policy, &snapshot, state.clock.now());
    let requirements = Requirements {
        input: 1024,
        output: 512,
        ..Default::default()
    };
    let response = router
        .simulate(&req, &role, &requirements)
        .map_err(ServerError::bad_request)?;
    Ok(Json(response))
}

// ---- Plans -----------------------------------------------------------------

async fn create_plan(
    State(state): State<DaemonState>,
    ApiJson(req): ApiJson<CreatePlanRequest>,
) -> Result<Json<PlanView>, ServerError> {
    let now = state.clock.now();
    let goal = planning::goal(Some(&req.goal), false, None).map_err(ServerError::bad_request)?;
    let mut policy = {
        let cfg = state.config.read().await;
        cfg.authorize_team(&req.project, &req.team)?
    };
    if let Some(mode) = req.plan_review {
        if policy.plan_review.mode == PlanReviewMode::On && mode != PlanReviewMode::On {
            return Err(ServerError::forbidden(
                "cannot weaken mandatory plan review mode `on`",
            ));
        }
        policy.plan_review.mode = mode;
    }

    let constraints = req
        .constraints
        .iter()
        .map(|v| redact(v).into_owned())
        .collect();
    let plan = register_plan(&state, &policy, constraints).await?;
    if let Some(repo) = &policy.limits.repository {
        let run = Run {
            id: RunId::new(),
            project: req.project,
            team: req.team,
            mode: RunMode::Standard,
            goal,
            plan_id: Some(plan.id),
            plan_review: policy.plan_review.mode,
            scope: None,
            base_commit: resolve_git_head(repo).await,
            state: RunState::Pending,
            created_at: now,
            updated_at: now,
            coordinator_generation: 0,
            lead_ack: None,
            execute_on_approval: false,
            deadline_extension_minutes: 0,
        };
        state.store.insert_run(&run).await?;
        let planning = state
            .scheduler
            .start_run(run, policy, RunState::Planning)
            .await?;
        start_planning(&state, plan.id, planning.id, false).await?;
    }

    build_plan_view(&state, plan.id).await.map(Json)
}

async fn register_plan(
    state: &DaemonState,
    policy: &EffectivePolicy,
    constraints: Vec<String>,
) -> Result<Plan, ServerError> {
    let now = state.clock.now();
    let lead = WorkerId::new();
    let mandatory = policy.plan_review.mode == PlanReviewMode::On;
    let debate = Debate::new(
        policy,
        lead,
        mandatory,
        policy.limits.max_estimated_api_usd_micros,
        now,
    );
    let plan = debate.plan().clone();
    state.store.insert_plan(&plan).await?;
    {
        let mut reg = state.plans.lock().await;
        reg.debates.insert(plan.id, debate);
        reg.leads.insert(plan.id, lead);
        reg.constraints.insert(plan.id, constraints);
    }
    state
        .events
        .emit(
            None,
            Actor::Operator,
            EventKind::PlanStateChanged {
                plan_id: plan.id,
                from: PlanState::Draft,
                to: plan.state,
            },
        )
        .await?;

    Ok(plan)
}

async fn start_planning(
    state: &DaemonState,
    plan: PlanId,
    run: RunId,
    execute: bool,
) -> Result<(), ServerError> {
    state
        .plans
        .lock()
        .await
        .planning_runs
        .insert(plan, (run, execute));
    state.scheduler.dispatch_planner(run, false).await
}

async fn show_plan(
    State(state): State<DaemonState>,
    ApiPath(plan_id): ApiPath<PlanId>,
) -> Result<Json<PlanView>, ServerError> {
    build_plan_view(&state, plan_id).await.map(Json)
}

async fn request_plan_review(
    State(state): State<DaemonState>,
    ApiPath(plan_id): ApiPath<PlanId>,
) -> Result<Json<PlanView>, ServerError> {
    let now = state.clock.now();
    let mut plan = state.store.get_plan(plan_id).await?;
    let prev = plan.state;
    if plan.current_revision.0 == 0 {
        return Err(ServerError::conflict(
            "cannot review a plan with no submitted revisions",
        ));
    }
    let open_blockers = state
        .store
        .list_questions(plan_id, true)
        .await?
        .into_iter()
        .any(|q| q.blocking);
    if open_blockers {
        return Err(ServerError::conflict(
            "blocking clarification questions must be answered before requesting review",
        ));
    }
    if let Some(debate) = state.plans.lock().await.debates.get_mut(&plan_id) {
        debate.request_review(now).map_err(ServerError::conflict)?;
    }
    plan.state = plan.state.transition(PlanState::ReviewPending)?;
    plan.updated_at = now;
    state.store.update_plan(&plan, prev).await?;
    state
        .events
        .emit(
            None,
            Actor::Operator,
            EventKind::PlanStateChanged {
                plan_id,
                from: prev,
                to: PlanState::ReviewPending,
            },
        )
        .await?;
    let linked = state
        .plans
        .lock()
        .await
        .planning_runs
        .get(&plan_id)
        .copied();
    if let Some((run, _)) = linked {
        state.scheduler.dispatch_planner(run, true).await?;
    }
    build_plan_view(&state, plan_id).await.map(Json)
}

pub(crate) async fn notify_plan_lead(
    state: &DaemonState,
    plan_id: PlanId,
    body: String,
) -> Result<(), ServerError> {
    let reg = state.plans.lock().await;
    let Some(&(run_id, _)) = reg.planning_runs.get(&plan_id) else {
        return Ok(());
    };
    let Some(&recipient) = reg.leads.get(&plan_id) else {
        return Ok(());
    };
    drop(reg);
    let msg = NewMessage {
        run_id,
        sender: Actor::Daemon,
        recipient,
        task_id: None,
        correlation_id: None,
        idempotency_key: IdempotencyKey(format!("plan-{}", uuid::Uuid::new_v4().simple())),
        kind: MessageKind::System,
        body: redact(&body).chars().take(4096).collect(),
    };
    state.store.enqueue_message(&msg, state.clock.now()).await?;
    state.scheduler.wake_worker(recipient).await;
    Ok(())
}

async fn answer_plan_question(
    State(state): State<DaemonState>,
    ApiPath((plan_id, question_id)): ApiPath<(PlanId, QuestionId)>,
    ApiJson(req): ApiJson<AnswerQuestionRequest>,
) -> Result<Json<AnswerQuestionResponse>, ServerError> {
    let text = redact(req.answer.trim()).into_owned();
    if text.is_empty() {
        return Err(ServerError::bad_request("answer text must not be empty"));
    }
    let now = state.clock.now();
    let mut plan = state.store.get_plan(plan_id).await?;
    if plan.state.is_terminal() {
        return Err(ServerError::conflict(
            "cannot answer questions on a terminal plan",
        ));
    }
    if !state
        .store
        .list_questions(plan_id, false)
        .await?
        .iter()
        .any(|q| q.id == question_id)
    {
        return Err(ServerError::not_found(
            "question does not belong to this plan",
        ));
    }
    let answer = Answer {
        text: text.clone(),
        answered_by: Actor::Operator,
        answered_at: now,
    };
    let updated_q = state.store.answer_question(question_id, &answer).await?;
    let decision = Decision {
        id: rookery_core::ids::DecisionId::new(),
        run_id: None,
        plan_id: Some(plan_id),
        subject: DecisionSubject::Clarification { question_id },
        summary: text.clone(),
        decided_by: Actor::Operator,
        decided_at: now,
    };
    state.store.insert_decision(&decision).await?;

    if let Some(debate) = state.plans.lock().await.debates.get_mut(&plan_id) {
        let _ = debate.answer(question_id, &text, now);
    }

    // If no blocking unanswered questions remain and plan was WaitingClarification, transition to Revised.
    if plan.state == PlanState::WaitingClarification {
        let remaining_blockers = state
            .store
            .list_questions(plan_id, true)
            .await?
            .into_iter()
            .any(|q| q.blocking);
        if !remaining_blockers {
            let prev = plan.state;
            plan.state = plan.state.transition(PlanState::Revised)?;
            plan.updated_at = now;
            state.store.update_plan(&plan, prev).await?;
            state
                .events
                .emit(
                    None,
                    Actor::Operator,
                    EventKind::PlanStateChanged {
                        plan_id,
                        from: prev,
                        to: PlanState::Revised,
                    },
                )
                .await?;
        }
    }

    state
        .events
        .emit(
            None,
            Actor::Operator,
            EventKind::ClarificationAnswered {
                plan_id,
                question_id,
            },
        )
        .await?;

    notify_plan_lead(
        &state,
        plan_id,
        format!("Clarification {question_id} was answered. Read the decision and update the plan."),
    )
    .await?;
    Ok(Json(AnswerQuestionResponse {
        question_id,
        question: updated_q,
    }))
}

async fn approve_plan(
    State(state): State<DaemonState>,
    ApiPath(plan_id): ApiPath<PlanId>,
    ApiJson(req): ApiJson<ApprovePlanRequest>,
) -> Result<Json<ApprovalView>, ServerError> {
    let now = state.clock.now();
    let mut plan = state.store.get_plan(plan_id).await?;
    if plan.current_revision.0 == 0 || req.revision != plan.current_revision {
        return Err(ServerError::conflict(format!(
            "revision {} is not current (current revision is {})",
            req.revision, plan.current_revision
        )));
    }
    let revision = state.store.get_revision(plan_id, req.revision).await?;
    if !revision.verify_digest() {
        return Err(ServerError::conflict(
            "plan revision digest verification failed",
        ));
    }
    let open_blockers = state
        .store
        .list_questions(plan_id, true)
        .await?
        .into_iter()
        .any(|q| q.blocking);
    if open_blockers {
        return Err(ServerError::conflict(
            "blocking clarification questions remain unanswered",
        ));
    }
    if matches!(
        plan.state,
        PlanState::ReviewPending | PlanState::Reviewing | PlanState::WaitingClarification
    ) {
        return Err(ServerError::conflict(format!(
            "plan cannot be approved while in state `{:?}`",
            plan.state
        )));
    }

    let pending = Approval {
        id: ApprovalId::new(),
        run_id: None,
        subject: ApprovalSubject::PlanRevision {
            plan_id,
            revision: revision.revision,
            digest: revision.digest.clone(),
        },
        state: ApprovalState::Pending,
        requested_at: now,
        resolved_by: None,
        resolved_at: None,
        reason: None,
    };
    let granted_preview = Approval {
        state: ApprovalState::Granted,
        resolved_by: Some(Actor::Operator),
        resolved_at: Some(now),
        reason: Some("operator approved current plan revision".into()),
        ..pending.clone()
    };

    let prev = plan.state;
    if plan.state != PlanState::Ready {
        return Err(ServerError::conflict(
            "only a ready plan revision may be approved",
        ));
    }
    let before_approve = plan.state;
    plan.state = plan.state.transition(PlanState::Approved)?;
    plan.updated_at = now;

    // Validate through Debate if tracked in memory and already in Ready state.
    if let Some(debate) = state.plans.lock().await.debates.get_mut(&plan_id) {
        if debate.plan().state == PlanState::Ready {
            let cfg = state.config.read().await;
            if let Ok(policy) = cfg.authorize_team(&plan.project, &plan.team) {
                debate
                    .approve(&revision.basis, &granted_preview, &policy, now)
                    .map_err(ServerError::conflict)?;
            }
        }
    }

    state.store.insert_approval(&pending).await?;
    let approval = state
        .store
        .resolve_approval(
            pending.id,
            ApprovalState::Granted,
            &Actor::Operator,
            Some("operator approved current plan revision"),
            now,
        )
        .await?;
    state.store.update_plan(&plan, before_approve).await?;

    state
        .events
        .emit(
            None,
            Actor::Operator,
            EventKind::ApprovalResolved {
                approval_id: approval.id,
                state: ApprovalState::Granted,
            },
        )
        .await?;
    state
        .events
        .emit(
            None,
            Actor::Operator,
            EventKind::PlanStateChanged {
                plan_id,
                from: prev,
                to: PlanState::Approved,
            },
        )
        .await?;

    let linked = state.plans.lock().await.planning_runs.remove(&plan_id);
    if let Some((id, execute)) = linked {
        let run = state.store.get_run(id).await?;
        if run.state == RunState::Planning {
            if execute {
                let policy = state
                    .config
                    .read()
                    .await
                    .authorize_team(&run.project, &run.team)?;
                state
                    .scheduler
                    .start_run(run, policy, RunState::Running)
                    .await?;
            } else {
                state
                    .scheduler
                    .stop_run(id, rookery_core::api::operator::StopMode::StopWorkers)
                    .await?;
            }
        }
    }

    Ok(Json(ApprovalView {
        approval_id: approval.id,
        approval,
    }))
}

pub(crate) async fn build_plan_view(
    state: &DaemonState,
    plan_id: PlanId,
) -> Result<PlanView, ServerError> {
    let plan = state.store.get_plan(plan_id).await?;
    let revisions = state.store.list_revisions(plan_id).await?;
    let findings = state.store.list_findings(plan_id, None).await?;
    let questions = state.store.list_questions(plan_id, false).await?;
    let decisions = state.store.list_decisions(None, Some(plan_id)).await?;
    let approvals: Vec<Approval> = state
        .store
        .list_approvals(None, None)
        .await?
        .into_iter()
        .filter(|a| {
            matches!(
                &a.subject,
                ApprovalSubject::PlanRevision { plan_id: pid, .. } if *pid == plan_id
            )
        })
        .collect();

    let blocked_reason = compute_plan_blocked_reason(&plan, &revisions, &questions, &approvals);
    Ok(PlanView {
        plan,
        revisions,
        findings,
        questions,
        decisions,
        approvals,
        blocked_reason,
    })
}

fn compute_plan_blocked_reason(
    plan: &Plan,
    revisions: &[rookery_core::domain::plan::PlanRevision],
    questions: &[rookery_core::domain::review::ClarificationQuestion],
    approvals: &[Approval],
) -> Option<String> {
    if plan.current_revision.0 == 0 {
        return Some("no plan revision submitted yet".into());
    }
    if questions.iter().any(|q| q.blocking && q.answer.is_none()) {
        return Some("unanswered blocking clarification question(s)".into());
    }
    if matches!(plan.state, PlanState::ReviewPending | PlanState::Reviewing) {
        return Some("independent plan review in progress".into());
    }
    if !plan.state.permits_writers() {
        return Some(format!(
            "plan is in state `{:?}`, approval required",
            plan.state
        ));
    }
    let Some(latest) = revisions.last() else {
        return Some("missing current plan revision".into());
    };
    let has_valid_approval = approvals.iter().any(|a| a.authorizes(&latest.digest));
    if !has_valid_approval {
        return Some("no valid approval for current revision digest".into());
    }
    None
}

// ---- Approvals -------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
struct ApprovalListQuery {
    state: Option<ApprovalState>,
    run: Option<RunId>,
}

async fn list_approvals(
    State(state): State<DaemonState>,
    ApiQuery(query): ApiQuery<ApprovalListQuery>,
) -> Result<Json<ApprovalList>, ServerError> {
    let approvals = state.store.list_approvals(query.state, query.run).await?;
    Ok(Json(ApprovalList { approvals }))
}

async fn resolve_approval(
    State(state): State<DaemonState>,
    ApiPath(approval_id): ApiPath<ApprovalId>,
    ApiJson(req): ApiJson<ResolveApprovalRequest>,
) -> Result<Json<ApprovalView>, ServerError> {
    let now = state.clock.now();
    let target_state = match req.decision {
        ApprovalDecision::Grant => ApprovalState::Granted,
        ApprovalDecision::Deny => ApprovalState::Denied,
    };
    let redacted_reason = req.reason.as_deref().map(|r| redact(r).into_owned());
    let resolved = state
        .store
        .resolve_approval(
            approval_id,
            target_state,
            &Actor::Operator,
            redacted_reason.as_deref(),
            now,
        )
        .await?;

    state
        .events
        .emit(
            resolved.run_id,
            Actor::Operator,
            EventKind::ApprovalResolved {
                approval_id: resolved.id,
                state: resolved.state,
            },
        )
        .await?;

    // If this approval corresponds to a live provider request (e.g. Codex
    // command/file approval), deliver the operator decision to the worker session.
    if let ApprovalSubject::ProviderRequest {
        worker_id,
        request_id,
        ..
    } = &resolved.subject
    {
        state
            .scheduler
            .resolve_provider_approval(*worker_id, *request_id, req.decision, redacted_reason)
            .await;
    }

    Ok(Json(ApprovalView {
        approval_id: resolved.id,
        approval: resolved,
    }))
}

// ---- Events SSE ------------------------------------------------------------

async fn events_stream(
    State(state): State<DaemonState>,
    ApiQuery(query): ApiQuery<EventStreamQuery>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    let last_id = EventBus::parse_last_event_id(&headers);
    let sse = state
        .events
        .sse_stream(last_id, query.run, None, state.shutdown_tx.subscribe())
        .await?;
    Ok(sse.into_response())
}

// ---- Helpers ---------------------------------------------------------------

fn default_harness(provider: ProviderKind) -> HarnessKind {
    match provider {
        ProviderKind::Claude => HarnessKind::ClaudeCode,
        ProviderKind::Codex => HarnessKind::Codex,
        ProviderKind::Google => HarnessKind::Antigravity,
        ProviderKind::Local => HarnessKind::QwenCode,
    }
}

async fn resolve_git_head(repo: &Path) -> Option<CommitSha> {
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(repo)
        .arg("rev-parse")
        .arg("HEAD")
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8(out.stdout).ok()?;
    CommitSha::new(sha.trim()).ok()
}

/// Minimal `ProcessLauncher` used strictly for read-only `--version` probes
/// in `profiles verify` / `catalog verify`. Never used for worker sessions!
struct DirectProbeLauncher {
    cwd: PathBuf,
    children: tokio::sync::Mutex<
        std::collections::HashMap<rookery_core::ids::ProcessId, tokio::process::Child>,
    >,
}

impl DirectProbeLauncher {
    fn new(cwd: PathBuf) -> Self {
        Self {
            cwd,
            children: tokio::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }
}

#[async_trait::async_trait]
impl ProcessLauncher for DirectProbeLauncher {
    async fn spawn(
        &self,
        cmd: CommandSpec,
    ) -> Result<
        rookery_core::traits::runtime::SupervisedProcess,
        rookery_core::traits::runtime::RuntimeError,
    > {
        use rookery_core::traits::runtime::{
            ProcessIdentity, RuntimeError, RuntimeErrorKind, SupervisedProcess,
        };
        let mut child = tokio::process::Command::new(&cmd.program)
            .args(&cmd.args)
            .current_dir(&self.cwd)
            .env_clear()
            .envs(&cmd.env)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| RuntimeError::new(RuntimeErrorKind::Spawn, e.to_string()))?;
        let pid = child.id();
        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let id = rookery_core::ids::ProcessId::new();
        self.children.lock().await.insert(id, child);
        Ok(SupervisedProcess {
            id,
            identity: ProcessIdentity {
                kind: RuntimeKind::Native,
                pid,
                start_marker: None,
                instance_id: None,
                group_id: pid,
            },
            stdin: stdin.map(|s| Box::new(s) as Box<dyn tokio::io::AsyncWrite + Send + Unpin>),
            stdout: stdout.map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Send + Unpin>),
            stderr: stderr.map(|s| Box::new(s) as Box<dyn tokio::io::AsyncRead + Send + Unpin>),
        })
    }

    async fn wait(
        &self,
        id: rookery_core::ids::ProcessId,
    ) -> Result<
        rookery_core::traits::runtime::ExitReport,
        rookery_core::traits::runtime::RuntimeError,
    > {
        use rookery_core::traits::runtime::{ExitReport, RuntimeError, RuntimeErrorKind};
        let mut child = self.children.lock().await.remove(&id).ok_or_else(|| {
            RuntimeError::new(RuntimeErrorKind::NotFound, "unknown probe process")
        })?;
        let status = child
            .wait()
            .await
            .map_err(|e| RuntimeError::new(RuntimeErrorKind::Io, e.to_string()))?;
        Ok(ExitReport {
            code: status.code(),
            signal: None,
        })
    }

    async fn terminate(
        &self,
        id: rookery_core::ids::ProcessId,
        _grace: std::time::Duration,
    ) -> Result<
        rookery_core::traits::runtime::TerminationReport,
        rookery_core::traits::runtime::RuntimeError,
    > {
        if let Some(mut child) = self.children.lock().await.remove(&id) {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        Ok(rookery_core::traits::runtime::TerminationReport {
            exit: None,
            tree_gone: true,
            forced: true,
        })
    }
}
