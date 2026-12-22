//! End-to-end tests for the authenticated loopback `OperatorClient` and all
//! daemon-backed CLI commands against a real loopback HTTP/1.1 + SSE mock server.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use clap::Parser;
use rookery_cli::cli::Cli;
use rookery_cli::client::{DaemonConnection, DaemonStarter, OperatorClient};
use rookery_cli::commands::{execute, execute_with_starter};
use rookery_cli::error::{CliError, CliResult};
use rookery_cli::paths::{write_private_file, RookeryPaths};
use rookery_core::api::operator::{
    AnswerQuestionResponse, ApprovalView, BootstrapCodeResponse, CheckStatus, CleanupResponse,
    CreateRunResponse, DaemonStatus, DecisionList, DiscoverResponse, DoctorCheck, DoctorReport,
    DryRunReport, DryRunRole, LocalModelView, LogsResponse, MessageAccepted, ModelList, PlanView,
    ProfileList, ReauthenticateResponse, RouteList, RoutingExplanation, RunControlResponse,
    RunStatus, RunUsage, ScopeView, SimulateRoutingResponse, SimulatedRoute, StopReport,
    VerifyProfileResponse, VerifyRouteResponse,
};
use rookery_core::api::{Ack, ApiError, API_VERSION};
use rookery_core::config::{EffectivePolicy, InferenceBackend, PlanReviewConfig, ProjectPolicy};
use rookery_core::digest::ContentDigest;
use rookery_core::domain::approval::{Approval, ApprovalState, ApprovalSubject};
use rookery_core::domain::catalog::{CostInfo, ModelSelector, RouteDecision, RouteEntry};
use rookery_core::domain::event::{Event, EventKind, OutputStream};
use rookery_core::domain::message::MessageState;
use rookery_core::domain::plan::{Plan, PlanReviewMode, PlanState};
use rookery_core::domain::profile::{ObservedIdentity, Profile, VerificationStatus};
use rookery_core::domain::provider::{
    Actor, BillingMode, ComplexityBand, DataPolicy, HarnessKind, ModelCapability, ProviderKind,
    QualityTier, RiskLevel,
};
use rookery_core::domain::review::{Answer, ClarificationQuestion, Decision, DecisionSubject};
use rookery_core::domain::run::{Run, RunMode, RunState};
use rookery_core::domain::security::{ScopeDocument, ScopeState, SecurityScope};
use rookery_core::error::{ErrorCode, ExitCode};
use rookery_core::ids::{
    AccountRef, ApprovalId, DecisionId, LocalModelRef, MessageId, PlanId, ProfileName, ProjectId,
    QuestionId, RevisionNumber, RouteId, RunId, RuntimeLabel, ScopeId, TaskId, TeamName, WorkerId,
};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::adapter::{DiscoveredModel, ModelAccess};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TEST_TOKEN: &str = "op-token-canary-9a8b7c6d5e4f3a2b1c";

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: String,
}

#[derive(Clone)]
struct MockReply {
    status: u16,
    content_type: &'static str,
    body: String,
}

impl MockReply {
    fn json<T: serde::Serialize>(status: u16, payload: &T) -> Self {
        Self {
            status,
            content_type: "application/json",
            body: serde_json::to_string(payload).unwrap(),
        }
    }

    fn sse(body: impl Into<String>) -> Self {
        Self {
            status: 200,
            content_type: "text/event-stream",
            body: body.into(),
        }
    }
}

type Handler = Arc<dyn Fn(&RecordedRequest) -> MockReply + Send + Sync>;

struct MockServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    _handle: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start(expected_token: &'static str, handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = Arc::clone(&requests);

        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let handler = Arc::clone(&handler);
                let reqs_clone = Arc::clone(&reqs_clone);
                tokio::spawn(async move {
                    if let Some(req) = read_http_request(&mut stream).await {
                        let auth_ok = req
                            .headers
                            .get("authorization")
                            .is_some_and(|v| v == &format!("Bearer {expected_token}"));
                        reqs_clone.lock().unwrap().push(req.clone());
                        let reply = if !auth_ok {
                            MockReply::json(
                                401,
                                &ApiError {
                                    code: ErrorCode::Unauthorized,
                                    message: "missing or invalid operator bearer token".into(),
                                    details: None,
                                },
                            )
                        } else {
                            handler(&req)
                        };
                        let reason = match reply.status {
                            200 => "OK",
                            400 => "Bad Request",
                            401 => "Unauthorized",
                            403 => "Forbidden",
                            404 => "Not Found",
                            409 => "Conflict",
                            _ => "Error",
                        };
                        let resp = format!(
                            "HTTP/1.1 {} {reason}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            reply.status,
                            reply.content_type,
                            reply.body.len(),
                            reply.body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    }
                });
            }
        });

        Self {
            addr,
            requests,
            _handle: handle,
        }
    }

    fn take_requests(&self) -> Vec<RecordedRequest> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<RecordedRequest> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }
    let header_str = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = header_str.lines();
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();

    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while buf.len() - header_end < content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = String::from_utf8_lossy(&buf[header_end..header_end + content_len]).into_owned();
    Some(RecordedRequest {
        method,
        target,
        headers,
        body,
    })
}

fn setup_state_dir(addr: Option<SocketAddr>, token: &str) -> TempDir {
    let dir = TempDir::new().unwrap();
    if let Some(a) = addr {
        std::fs::write(dir.path().join("daemon.addr"), a.to_string()).unwrap();
    }
    write_private_file(&dir.path().join("operator.token"), token.as_bytes()).unwrap();
    dir
}

fn ts() -> Timestamp {
    Timestamp::from_unix_millis(1_766_000_000_000).unwrap()
}

fn sample_profile(name: &str) -> Profile {
    Profile {
        name: ProfileName::new(name).unwrap(),
        provider: ProviderKind::Codex,
        harness: HarnessKind::Codex,
        runtime: RuntimeLabel::new("isolated-codex").unwrap(),
        account_ref: Some(AccountRef::new("personal-codex").unwrap()),
        local_model: None,
        default_route: Some(RouteId::new("codex-premium").unwrap()),
        verification: VerificationStatus::Unverified,
        observed_identity: None,
        created_at: ts(),
        updated_at: ts(),
    }
}

fn sample_run(id: RunId, state: RunState) -> Run {
    Run {
        id,
        project: ProjectId::new("demo").unwrap(),
        team: TeamName::new("feature").unwrap(),
        mode: RunMode::Standard,
        goal: Some("Implement format_cents".into()),
        plan_id: None,
        plan_review: PlanReviewMode::Off,
        scope: None,
        base_commit: None,
        state,
        created_at: ts(),
        updated_at: ts(),
        coordinator_generation: 0,
        lead_ack: None,
        execute_on_approval: false,
        deadline_extension_minutes: 0,
    }
}

async fn run_cli(state_dir: &std::path::Path, args: &[&str]) -> (ExitCode, String, String) {
    let mut full = vec!["rookery", "--state-dir", state_dir.to_str().unwrap()];
    full.extend_from_slice(args);
    let cli = Cli::try_parse_from(&full).unwrap();
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let code = execute(cli, &mut stdout, &mut stderr).await;
    (
        code,
        String::from_utf8(stdout).unwrap(),
        String::from_utf8(stderr).unwrap(),
    )
}

#[test]
fn rejects_non_loopback_and_credential_urls() {
    for bad in [
        "0.0.0.0:8080",
        "192.168.1.50:8080",
        "http://example.com:8080",
        "http://user:pass@127.0.0.1:8080",
        "http://127.0.0.1:8080?token=secret",
        "https://127.0.0.1:8080",
        "127.0.0.1:0",
    ] {
        let err = DaemonConnection::parse_loopback_addr(bad).unwrap_err();
        assert_eq!(err.exit_code(), ExitCode::Config, "input `{bad}` -> {err}");
    }

    assert!(DaemonConnection::parse_loopback_addr("127.0.0.1:41234").is_ok());
    assert!(DaemonConnection::parse_loopback_addr("[::1]:41234").is_ok());
    assert!(DaemonConnection::parse_loopback_addr("localhost:41234").is_ok());
    assert!(DaemonConnection::parse_loopback_addr("http://127.0.0.1:41234").is_ok());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_world_readable_operator_token_file() {
    use std::os::unix::fs::PermissionsExt;
    let dir = setup_state_dir(Some("127.0.0.1:41234".parse().unwrap()), TEST_TOKEN);
    std::fs::set_permissions(
        dir.path().join("operator.token"),
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    let (code, _out, err) = run_cli(dir.path(), &["--json", "daemon", "status"]).await;
    assert_eq!(code, ExitCode::Unauthorized);
    assert!(err.contains("insecure permissions 0644"), "{err}");
    assert!(
        !err.contains(TEST_TOKEN),
        "token must never appear in errors"
    );
}

#[tokio::test]
async fn bearer_auth_and_error_exit_code_mapping() {
    let server = MockServer::start(
        TEST_TOKEN,
        Arc::new(|req| match (req.method.as_str(), req.target.as_str()) {
            ("GET", "/v1/daemon/status") => MockReply::json(
                200,
                &DaemonStatus {
                    version: "0.1.0".into(),
                    api_version: API_VERSION.into(),
                    pid: 4242,
                    started_at: ts(),
                    bind: "127.0.0.1:41234".into(),
                    active_runs: 1,
                    active_workers: 1,
                },
            ),
            ("DELETE", "/v1/profiles/busy-lab") => MockReply::json(
                409,
                &ApiError {
                    code: ErrorCode::Conflict,
                    message: format!(
                        "profile `busy-lab` is referenced by active run (leak {TEST_TOKEN})"
                    ),
                    details: None,
                },
            ),
            ("POST", "/v1/profiles/busy-lab/rename") => MockReply::json(
                409,
                &ApiError {
                    code: ErrorCode::Conflict,
                    message: "profile `busy-lab` is in use by an active run".into(),
                    details: None,
                },
            ),
            ("POST", "/v1/profiles/busy-lab/reauthenticate") => MockReply::json(
                409,
                &ApiError {
                    code: ErrorCode::Conflict,
                    message: "cannot reauthenticate `busy-lab` while referenced by an active run"
                        .into(),
                    details: None,
                },
            ),
            ("GET", "/v1/catalog/routes/missing") => MockReply::json(
                404,
                &ApiError {
                    code: ErrorCode::NotFound,
                    message: "route `missing` not found".into(),
                    details: None,
                },
            ),
            ("POST", "/v1/runs") => MockReply::json(
                403,
                &ApiError {
                    code: ErrorCode::Forbidden,
                    message: "denied by local-only policy".into(),
                    details: None,
                },
            ),
            _ => MockReply::json(
                404,
                &ApiError {
                    code: ErrorCode::NotFound,
                    message: "not found".into(),
                    details: None,
                },
            ),
        }),
    )
    .await;

    // 1. Wrong token -> 401 -> ExitCode::Unauthorized (8).
    let wrong_dir = setup_state_dir(Some(server.addr), "wrong-token-12345678");
    let (code, _out, err) = run_cli(wrong_dir.path(), &["--json", "profiles", "list"]).await;
    assert_eq!(code, ExitCode::Unauthorized);
    let err_json: serde_json::Value = serde_json::from_str(err.trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "unauthorized");
    assert_eq!(err_json["error"]["exit_code"], 8);

    // 2. Active-run blocking on remove / rename / reauthenticate -> ExitCode::Conflict (6)
    //    AND token canary leaked by server is redacted!
    let dir = setup_state_dir(Some(server.addr), TEST_TOKEN);
    let (code, _out, err) =
        run_cli(dir.path(), &["--json", "profiles", "remove", "busy-lab"]).await;
    assert_eq!(code, ExitCode::Conflict);
    assert!(
        !err.contains(TEST_TOKEN),
        "bearer token leaked in error: {err}"
    );
    assert!(err.contains("[REDACTED]"), "{err}");

    let (code, _, _) = run_cli(dir.path(), &["profiles", "rename", "busy-lab", "new-lab"]).await;
    assert_eq!(code, ExitCode::Conflict);

    let (code, _, _) = run_cli(dir.path(), &["profiles", "reauthenticate", "busy-lab"]).await;
    assert_eq!(code, ExitCode::Conflict);

    // 3. Not found -> exit 5, Forbidden -> exit 4.
    let (code, _, _) = run_cli(dir.path(), &["catalog", "show", "missing"]).await;
    assert_eq!(code, ExitCode::NotFound);

    let (code, _, _) = run_cli(
        dir.path(),
        &[
            "run",
            "--project",
            "demo",
            "--team",
            "feature",
            "--goal",
            "test",
        ],
    )
    .await;
    assert_eq!(code, ExitCode::PolicyDenied);

    // Ensure token was sent strictly in header and NEVER in target URL.
    for req in server.take_requests() {
        assert!(!req.target.contains(TEST_TOKEN));
        assert!(req.headers.contains_key("authorization"));
    }
}

#[tokio::test]
async fn full_operator_command_surface_and_json_snapshots() {
    let run_id = RunId::new();
    let task_id = TaskId::new();
    let agent_id = WorkerId::new();
    let plan_id = PlanId::new();
    let question_id = QuestionId::new();
    let scope_id = ScopeId::new();
    let approval_id = ApprovalId::new();
    let msg_id = MessageId::new();
    let decision_id = DecisionId::new();

    let server = MockServer::start(
        TEST_TOKEN,
        Arc::new(
            move |req| match (req.method.as_str(), req.target.as_str()) {
                ("GET", "/v1/daemon/status") => MockReply::json(
                    200,
                    &DaemonStatus {
                        version: "0.1.0".into(),
                        api_version: API_VERSION.into(),
                        pid: 4242,
                        started_at: ts(),
                        bind: "127.0.0.1:41234".into(),
                        active_runs: 1,
                        active_workers: 2,
                    },
                ),
                ("POST", "/v1/daemon/stop") => MockReply::json(
                    200,
                    &StopReport {
                        checkpointed: 2,
                        terminated: 0,
                        message: "checkpointed workers cleanly".into(),
                    },
                ),
                ("POST", "/v1/profiles") => MockReply::json(200, &sample_profile("codex-lab")),
                ("GET", "/v1/profiles") => MockReply::json(
                    200,
                    &ProfileList {
                        profiles: vec![sample_profile("codex-lab")],
                    },
                ),
                ("POST", "/v1/profiles/codex-lab/verify") => MockReply::json(
                    200,
                    &VerifyProfileResponse {
                        profile: ProfileName::new("codex-lab").unwrap(),
                        status: VerificationStatus::Verified {
                            at: ts(),
                            evidence: "codex-cli 0.174.0".into(),
                        },
                        identity: Some(ObservedIdentity {
                            account_label: Some("lab@example.invalid".into()),
                            model: Some("codex-5".into()),
                            billing_mode: Some(BillingMode::Subscription),
                            observed_at: ts(),
                        }),
                    },
                ),
                ("POST", "/v1/profiles/codex-lab/reauthenticate") => MockReply::json(
                    200,
                    &ReauthenticateResponse {
                        profile: ProfileName::new("codex-lab").unwrap(),
                        command: vec!["codex".into(), "login".into()],
                        instructions: "Run inside isolated-codex runtime".into(),
                    },
                ),
                ("POST", "/v1/profiles/codex-lab/rename") => {
                    MockReply::json(200, &sample_profile("codex-main"))
                }
                ("DELETE", "/v1/profiles/codex-main") => MockReply::json(200, &Ack { ok: true }),
                ("GET", "/v1/models") => MockReply::json(
                    200,
                    &ModelList {
                        models: vec![LocalModelView {
                            name: LocalModelRef::new("qwen-small").unwrap(),
                            profiles: vec![ProfileName::new("qwen-lab").unwrap()],
                            backend: InferenceBackend::Ollama,
                            model: "qwen3.5:9b".into(),
                            endpoint: "http://127.0.0.1:11434".into(),
                            max_concurrent: 1,
                            max_context_tokens: 8192,
                            capabilities: vec![ModelCapability::Read, ModelCapability::Review],
                        }],
                    },
                ),
                ("POST", "/v1/models") => MockReply::json(
                    200,
                    &LocalModelView {
                        name: LocalModelRef::new("qwen-small").unwrap(),
                        profiles: vec![ProfileName::new("qwen-lab").unwrap()],
                        backend: InferenceBackend::Ollama,
                        model: "qwen3.5:9b".into(),
                        endpoint: "http://127.0.0.1:11434".into(),
                        max_concurrent: 1,
                        max_context_tokens: 8192,
                        capabilities: vec![ModelCapability::Read],
                    },
                ),
                ("POST", "/v1/models/doctor") => MockReply::json(
                    200,
                    &DoctorReport {
                        checks: vec![DoctorCheck {
                            name: "ollama.endpoint".into(),
                            status: CheckStatus::Ok,
                            detail: "reachable on 127.0.0.1:11434".into(),
                            remedy: None,
                        }],
                    },
                ),
                ("GET", t) if t.starts_with("/v1/catalog/routes") => {
                    let entry = RouteEntry {
                        id: RouteId::new("codex-premium").unwrap(),
                        profile: ProfileName::new("codex-lab").unwrap(),
                        provider: ProviderKind::Codex,
                        harness: HarnessKind::Codex,
                        model: ModelSelector::Provider {
                            model_id: "codex-5".into(),
                        },
                        tier: QualityTier::Premium,
                        task_family_tiers: BTreeMap::new(),
                        billing_mode: BillingMode::Subscription,
                        capabilities: BTreeSet::from([ModelCapability::Edit]),
                        context_limit: Some(128_000),
                        cost: CostInfo::default(),
                        measured: None,
                        verification: VerificationStatus::Unverified,
                        allowed_projects: vec![],
                        local_inference_only: false,
                    };
                    if t == "/v1/catalog/routes/codex-premium" {
                        MockReply::json(200, &entry)
                    } else {
                        MockReply::json(
                            200,
                            &RouteList {
                                routes: vec![entry],
                            },
                        )
                    }
                }
                ("POST", "/v1/catalog/routes/codex-premium/verify") => MockReply::json(
                    200,
                    &VerifyRouteResponse {
                        route: RouteId::new("codex-premium").unwrap(),
                        status: VerificationStatus::Verified {
                            at: ts(),
                            evidence: "probe ok".into(),
                        },
                    },
                ),
                ("POST", "/v1/catalog/discover") => MockReply::json(
                    200,
                    &DiscoverResponse {
                        profile: ProfileName::new("codex-lab").unwrap(),
                        models: vec![DiscoveredModel {
                            model_id: "codex-5".into(),
                            source: "cli:models".into(),
                            access: ModelAccess::AvailableVerified,
                            billing_mode: BillingMode::Subscription,
                            context_limit: Some(128_000),
                            observed_at: ts(),
                        }],
                    },
                ),
                ("POST", "/v1/security/scopes") | ("GET", _)
                    if req.target.starts_with("/v1/security/scopes") =>
                {
                    let doc = ScopeDocument {
                        project: ProjectId::new("demo").unwrap(),
                        repositories: vec!["/srv/demo".into()],
                        test_environments: vec![],
                        authorization: "Owner authorized".into(),
                        permitted_operations: vec!["read".into()],
                        prohibited_targets: vec![],
                        prohibited_operations: vec![],
                        data_classification: "internal".into(),
                        data_policy: DataPolicy::LocalOnly,
                        network_allowlist: vec![],
                        max_minutes: Some(30),
                        expires_at: ts(),
                    };
                    let digest = SecurityScope::digest_of(&doc);
                    MockReply::json(
                        200,
                        &ScopeView {
                            scope: SecurityScope {
                                id: scope_id,
                                revision: RevisionNumber::FIRST,
                                document: doc,
                                digest,
                                digest_schema: 1,
                                state: ScopeState::Draft,
                                created_at: ts(),
                            },
                            approval: None,
                        },
                    )
                }
                ("POST", t) if t.ends_with("/approve") && t.starts_with("/v1/security/scopes/") => {
                    let doc = ScopeDocument {
                        project: ProjectId::new("demo").unwrap(),
                        repositories: vec!["/srv/demo".into()],
                        test_environments: vec![],
                        authorization: "Owner authorized".into(),
                        permitted_operations: vec!["read".into()],
                        prohibited_targets: vec![],
                        prohibited_operations: vec![],
                        data_classification: "internal".into(),
                        data_policy: DataPolicy::LocalOnly,
                        network_allowlist: vec![],
                        max_minutes: Some(30),
                        expires_at: ts(),
                    };
                    let digest = SecurityScope::digest_of(&doc);
                    MockReply::json(
                        200,
                        &ScopeView {
                            scope: SecurityScope {
                                id: scope_id,
                                revision: RevisionNumber::FIRST,
                                document: doc,
                                digest: digest.clone(),
                                digest_schema: 1,
                                state: ScopeState::Approved,
                                created_at: ts(),
                            },
                            approval: Some(Approval {
                                id: approval_id,
                                run_id: None,
                                subject: ApprovalSubject::ScopeRevision {
                                    scope_id,
                                    revision: RevisionNumber::FIRST,
                                    digest,
                                },
                                state: ApprovalState::Granted,
                                requested_at: ts(),
                                resolved_by: Some(Actor::Operator),
                                resolved_at: Some(ts()),
                                reason: None,
                            }),
                        },
                    )
                }
                ("POST", t) if t.ends_with("/revoke") && t.starts_with("/v1/security/scopes/") => {
                    let doc = ScopeDocument {
                        project: ProjectId::new("demo").unwrap(),
                        repositories: vec!["/srv/demo".into()],
                        test_environments: vec![],
                        authorization: "Owner authorized".into(),
                        permitted_operations: vec!["read".into()],
                        prohibited_targets: vec![],
                        prohibited_operations: vec![],
                        data_classification: "internal".into(),
                        data_policy: DataPolicy::LocalOnly,
                        network_allowlist: vec![],
                        max_minutes: Some(30),
                        expires_at: ts(),
                    };
                    let digest = SecurityScope::digest_of(&doc);
                    MockReply::json(
                        200,
                        &ScopeView {
                            scope: SecurityScope {
                                id: scope_id,
                                revision: RevisionNumber::FIRST,
                                document: doc,
                                digest,
                                digest_schema: 1,
                                state: ScopeState::Revoked,
                                created_at: ts(),
                            },
                            approval: None,
                        },
                    )
                }
                ("POST", "/v1/routing/simulate") => MockReply::json(
                    200,
                    &SimulateRoutingResponse {
                        results: vec![SimulatedRoute {
                            task: "Update documentation".into(),
                            complexity: ComplexityBand::Simple,
                            risk: RiskLevel::Low,
                            selected: Some(RouteId::new("qwen-economy").unwrap()),
                            reason: "least-cost qualified economy route".into(),
                            candidates: vec![],
                        }],
                    },
                ),
                ("GET", t) if t.ends_with("/routing") => MockReply::json(
                    200,
                    &RoutingExplanation {
                        task_id,
                        decisions: vec![RouteDecision {
                            run_id,
                            task_id,
                            policy_version: ContentDigest::of_bytes(b"policy"),
                            selected: Some(RouteId::new("qwen-economy").unwrap()),
                            reason: "deterministic selection".into(),
                            candidates: vec![],
                            escalated_from: None,
                            pinned: false,
                            decided_at: ts(),
                        }],
                    },
                ),
                ("GET", t) if t.ends_with("/usage") => MockReply::json(
                    200,
                    &RunUsage {
                        run_id,
                        records: vec![],
                        reservations: vec![],
                        by: None,
                        breakdown: vec![],
                    },
                ),
                ("POST", "/v1/runs") => {
                    let body: serde_json::Value = serde_json::from_str(&req.body).unwrap();
                    if body["dry_run"] == true {
                        let policy = EffectivePolicy {
                            project: ProjectId::new("demo").unwrap(),
                            team: TeamName::new("feature").unwrap(),
                            limits: ProjectPolicy {
                                allowed_profiles: vec![],
                                allowed_routes: vec![],
                                max_agents: 3,
                                max_minutes: 30,
                                max_code_review_rounds: 2,
                                max_plan_review_rounds: 2,
                                max_plan_review_seconds: 300,
                                plan_approval: Default::default(),
                                max_restarts_per_worker: 1,
                                allowed_billing_modes: vec![BillingMode::Local],
                                max_estimated_api_usd_micros: 0,
                                allow_auto_model_escalation: false,
                                data_policy: DataPolicy::LocalOnly,
                                allow_push: false,
                                allow_deploy: false,
                                allow_cybersecurity: false,
                                repository: None,
                                resilience: None,
                            },
                            roles: BTreeMap::new(),
                            routing: None,
                            plan_review: PlanReviewConfig::default(),
                            security: None,
                            efficiency: None,
                            version: ContentDigest::of_bytes(b"policy"),
                        };
                        MockReply::json(
                            200,
                            &CreateRunResponse::DryRun {
                                report: Box::new(DryRunReport {
                                    policy,
                                    roles: vec![DryRunRole {
                                        role: "lead".into(),
                                        profile: Some(ProfileName::new("codex-lab").unwrap()),
                                        provider: Some(ProviderKind::Codex),
                                        harness: Some(HarnessKind::Codex),
                                        runtime: Some(RuntimeLabel::new("isolated-codex").unwrap()),
                                        routes: vec![RouteId::new("codex-premium").unwrap()],
                                    }],
                                    base_commit: None,
                                    repository: Some("/srv/demo".into()),
                                    warnings: vec![],
                                    preflight: None,
                                    headroom: vec![],
                                }),
                            },
                        )
                    } else {
                        MockReply::json(
                            200,
                            &CreateRunResponse::Created {
                                run: sample_run(run_id, RunState::Pending),
                            },
                        )
                    }
                }
                ("POST", "/v1/plans") | ("GET", _) if req.target.starts_with("/v1/plans") => {
                    MockReply::json(
                        200,
                        &PlanView {
                            plan: Plan {
                                id: plan_id,
                                project: ProjectId::new("demo").unwrap(),
                                team: TeamName::new("adaptive").unwrap(),
                                state: PlanState::Draft,
                                current_revision: RevisionNumber::FIRST,
                                review_rounds: 0,
                                created_at: ts(),
                                updated_at: ts(),
                            },
                            revisions: vec![],
                            findings: vec![],
                            questions: vec![],
                            decisions: vec![],
                            approvals: vec![],
                            blocked_reason: None,
                        },
                    )
                }
                ("POST", t) if t.ends_with("/review") && t.starts_with("/v1/plans/") => {
                    MockReply::json(
                        200,
                        &PlanView {
                            plan: Plan {
                                id: plan_id,
                                project: ProjectId::new("demo").unwrap(),
                                team: TeamName::new("adaptive").unwrap(),
                                state: PlanState::Ready,
                                current_revision: RevisionNumber::FIRST,
                                review_rounds: 1,
                                created_at: ts(),
                                updated_at: ts(),
                            },
                            revisions: vec![],
                            findings: vec![],
                            questions: vec![],
                            decisions: vec![],
                            approvals: vec![],
                            blocked_reason: None,
                        },
                    )
                }
                ("POST", t) if t.ends_with("/answer") => MockReply::json(
                    200,
                    &AnswerQuestionResponse {
                        question_id,
                        question: ClarificationQuestion {
                            id: question_id,
                            plan_id,
                            revision: RevisionNumber::FIRST,
                            question: "Which DB?".into(),
                            why_needed: "Storage choice".into(),
                            options: vec!["SQLite".into()],
                            recommended_default: Some("SQLite".into()),
                            blocking: true,
                            answer: Some(Answer {
                                text: "SQLite".into(),
                                answered_by: Actor::Operator,
                                answered_at: ts(),
                            }),
                            created_at: ts(),
                        },
                    },
                ),
                ("POST", t) if t.ends_with("/approve") && t.starts_with("/v1/plans/") => {
                    MockReply::json(
                        200,
                        &ApprovalView {
                            approval_id,
                            approval: Approval {
                                id: approval_id,
                                run_id: None,
                                subject: ApprovalSubject::PlanRevision {
                                    plan_id,
                                    revision: RevisionNumber::FIRST,
                                    digest: ContentDigest::of_bytes(b"plan-rev-1"),
                                },
                                state: ApprovalState::Granted,
                                requested_at: ts(),
                                resolved_by: Some(Actor::Operator),
                                resolved_at: Some(ts()),
                                reason: None,
                            },
                        },
                    )
                }
                ("GET", t) if t == format!("/v1/runs/{run_id}") => MockReply::json(
                    200,
                    &RunStatus {
                        run: sample_run(run_id, RunState::Running),
                        tasks: vec![],
                        workers: vec![],
                        pending_approvals: vec![],
                        open_questions: vec![],
                    },
                ),
                ("GET", t) if t.starts_with(&format!("/v1/runs/{run_id}/logs")) => MockReply::json(
                    200,
                    &LogsResponse {
                        events: vec![Event {
                            sequence: 5,
                            run_id: Some(run_id),
                            at: ts(),
                            actor: Actor::Worker(agent_id),
                            kind: EventKind::WorkerOutput {
                                worker_id: agent_id,
                                stream: OutputStream::Assistant,
                                text: "All tests passed".into(),
                            },
                        }],
                        next_after: 5,
                    },
                ),
                ("GET", t) if t == format!("/v1/runs/{run_id}/agents/{agent_id}/attach") => {
                    let ev1 = serde_json::to_string(&Event {
                        sequence: 10,
                        run_id: Some(run_id),
                        at: ts(),
                        actor: Actor::Worker(agent_id),
                        kind: EventKind::WorkerOutput {
                            worker_id: agent_id,
                            stream: OutputStream::Assistant,
                            text: "hello from worker".into(),
                        },
                    })
                    .unwrap();
                    let ev2 = serde_json::to_string(&Event {
                        sequence: 11,
                        run_id: Some(run_id),
                        at: ts(),
                        actor: Actor::Daemon,
                        kind: EventKind::Diagnostic {
                            level: "info".into(),
                            message: "turn finished".into(),
                        },
                    })
                    .unwrap();
                    MockReply::sse(format!(
                        ": keepalive\nid: 10\ndata: {ev1}\n\nid: 11\ndata: {ev2}\n\n"
                    ))
                }
                ("POST", t) if t.ends_with("/messages") => MockReply::json(
                    200,
                    &MessageAccepted {
                        message_id: msg_id,
                        state: MessageState::Pending,
                        inserted: true,
                    },
                ),
                ("POST", t) if t.ends_with("/pause") => MockReply::json(
                    200,
                    &RunControlResponse {
                        run: sample_run(run_id, RunState::Paused),
                        message: "paused".into(),
                    },
                ),
                ("POST", t) if t.ends_with("/resume") => MockReply::json(
                    200,
                    &RunControlResponse {
                        run: sample_run(run_id, RunState::Running),
                        message: "resumed".into(),
                    },
                ),
                ("POST", t) if t.ends_with("/stop") => MockReply::json(
                    200,
                    &RunControlResponse {
                        run: sample_run(run_id, RunState::Stopping),
                        message: "checkpointing".into(),
                    },
                ),
                ("POST", t) if t.ends_with("/cleanup") => MockReply::json(
                    200,
                    &CleanupResponse {
                        removed: 2,
                        refused: 1,
                        preserved_patches: vec!["worker-1.patch".into()],
                    },
                ),
                ("GET", t) if t.ends_with("/decisions") => MockReply::json(
                    200,
                    &DecisionList {
                        decisions: vec![Decision {
                            id: decision_id,
                            run_id: Some(run_id),
                            plan_id: None,
                            subject: DecisionSubject::Other,
                            summary: "Keep SQLite WAL".into(),
                            decided_by: Actor::Operator,
                            decided_at: ts(),
                        }],
                    },
                ),
                ("POST", "/v1/auth/bootstrap-code") => MockReply::json(
                    200,
                    &BootstrapCodeResponse {
                        code: "one-time-boot-99887766".into(),
                        expires_at: ts(),
                    },
                ),
                _ => MockReply::json(
                    404,
                    &ApiError {
                        code: ErrorCode::NotFound,
                        message: format!("unhandled mock route: {} {}", req.method, req.target),
                        details: None,
                    },
                ),
            },
        ),
    )
    .await;

    let state = setup_state_dir(Some(server.addr), TEST_TOKEN);
    let tmp = TempDir::new().unwrap();

    // Prepare a valid scope TOML file and goal file.
    let scope_file = tmp.path().join("security-scope.toml");
    std::fs::write(
        &scope_file,
        format!(
            r#"
project = "demo"
repositories = ["/srv/demo"]
authorization = "Owner authorized"
data_classification = "internal"
data_policy = "local-only"
expires_at = "{}"
"#,
            ts()
        ),
    )
    .unwrap();
    let goal_file = tmp.path().join("goal.md");
    std::fs::write(&goal_file, "Add format_cents helper").unwrap();

    let run_id_s = run_id.to_string();
    let task_id_s = task_id.to_string();
    let agent_id_s = agent_id.to_string();
    let plan_id_s = plan_id.to_string();
    let q_id_s = question_id.to_string();
    let scope_id_s = scope_id.to_string();
    let scope_file_s = scope_file.to_str().unwrap();
    let goal_file_s = goal_file.to_str().unwrap();

    // Drive every operator API command in `--json` mode and verify structured JSON output.
    let cases: Vec<(Vec<&str>, &str)> = vec![
        (vec!["--json", "daemon", "status"], "active_runs"),
        (vec!["--json", "daemon", "start"], "active_runs"),
        (
            vec!["--json", "daemon", "stop", "--mode", "checkpoint"],
            "checkpointed",
        ),
        (
            vec![
                "--json",
                "profiles",
                "add",
                "--provider",
                "codex",
                "--name",
                "codex-lab",
            ],
            "codex-lab",
        ),
        (vec!["--json", "profiles", "list"], "profiles"),
        (
            vec!["--json", "profiles", "verify", "codex-lab"],
            "codex-cli 0.174.0",
        ),
        (
            vec!["--json", "profiles", "reauthenticate", "codex-lab"],
            "isolated-codex",
        ),
        (
            vec!["--json", "profiles", "rename", "codex-lab", "codex-main"],
            "codex-main",
        ),
        (
            vec!["--json", "profiles", "remove", "codex-main"],
            "\"ok\":true",
        ),
        (vec!["--json", "models", "list"], "qwen3.5:9b"),
        (
            vec![
                "--json",
                "models",
                "add",
                "--profile",
                "qwen-lab",
                "--backend",
                "ollama",
                "--model",
                "qwen3.5:9b",
            ],
            "qwen-small",
        ),
        (
            vec!["--json", "models", "doctor", "--profile", "qwen-lab"],
            "ollama.endpoint",
        ),
        (
            vec!["--json", "catalog", "list", "--purpose", "cybersecurity"],
            "codex-premium",
        ),
        (
            vec!["--json", "catalog", "show", "codex-premium"],
            "codex-5",
        ),
        (
            vec!["--json", "catalog", "verify", "codex-premium"],
            "probe ok",
        ),
        (
            vec!["--json", "catalog", "discover", "--profile", "codex-lab"],
            "available_verified",
        ),
        (
            vec![
                "--json",
                "security",
                "scope",
                "create",
                "--project",
                "demo",
                "--file",
                scope_file_s,
            ],
            &scope_id_s,
        ),
        (
            vec!["--json", "security", "scope", "show", &scope_id_s],
            "draft",
        ),
        (
            vec![
                "--json",
                "security",
                "scope",
                "approve",
                &scope_id_s,
                "--revision",
                "1",
            ],
            "approved",
        ),
        (
            vec!["--json", "security", "scope", "revoke", &scope_id_s],
            "revoked",
        ),
        (
            vec![
                "--json",
                "routing",
                "simulate",
                "--project",
                "demo",
                "--team",
                "adaptive",
                "--goal",
                "Update docs",
            ],
            "qwen-economy",
        ),
        (
            vec!["--json", "routing", "explain", &run_id_s, &task_id_s],
            "deterministic selection",
        ),
        (vec!["--json", "usage", &run_id_s], &run_id_s),
        (
            vec![
                "--json",
                "run",
                "--project",
                "demo",
                "--team",
                "feature",
                "--dry-run",
            ],
            "\"kind\":\"dry_run\"",
        ),
        (
            vec![
                "--json",
                "run",
                "--project",
                "demo",
                "--team",
                "feature",
                "--goal-file",
                goal_file_s,
            ],
            "\"kind\":\"created\"",
        ),
        (
            vec![
                "--json",
                "plan",
                "create",
                "--project",
                "demo",
                "--team",
                "adaptive",
                "--goal",
                "Build it",
            ],
            &plan_id_s,
        ),
        (vec!["--json", "plan", "show", &plan_id_s], &plan_id_s),
        (
            vec!["--json", "plan", "review", &plan_id_s],
            "\"review_rounds\":1",
        ),
        (
            vec!["--json", "plan", "answer", &plan_id_s, &q_id_s, "SQLite"],
            &q_id_s,
        ),
        (
            vec!["--json", "plan", "approve", &plan_id_s, "--revision", "1"],
            "granted",
        ),
        (vec!["--json", "status", &run_id_s], "running"),
        (
            vec![
                "--json",
                "logs",
                &run_id_s,
                "--agent",
                &agent_id_s,
                "--after",
                "1",
                "--limit",
                "20",
            ],
            "All tests passed",
        ),
        (
            vec!["--json", "message", &run_id_s, &agent_id_s, "Please review"],
            "\"inserted\":true",
        ),
        (vec!["--json", "pause", &run_id_s], "paused"),
        (vec!["--json", "resume", &run_id_s], "resumed"),
        (
            vec!["--json", "stop", &run_id_s, "--mode", "checkpoint"],
            "stopping",
        ),
        (vec!["--json", "cleanup", &run_id_s], "worker-1.patch"),
        (
            vec!["--json", "decisions", "list", &run_id_s],
            "Keep SQLite WAL",
        ),
    ];

    for (args, needle) in cases {
        let (code, out, err) = run_cli(state.path(), &args).await;
        assert_eq!(code, ExitCode::Success, "args={args:?} err={err}");
        let parsed: serde_json::Value = serde_json::from_str(out.trim())
            .unwrap_or_else(|e| panic!("invalid JSON for {args:?}: {e}\nraw={out}"));
        assert!(parsed.is_object(), "expected JSON object for {args:?}");
        assert!(
            out.contains(needle),
            "expected `{needle}` in `{out}` for {args:?}"
        );
    }

    // Test SSE attach command (two NDJSON events + Last-Event-ID header).
    let (code, out, err) = run_cli(
        state.path(),
        &[
            "--json",
            "attach",
            &run_id_s,
            &agent_id_s,
            "--last-event-id",
            "9",
            "--max-events",
            "2",
        ],
    )
    .await;
    assert_eq!(code, ExitCode::Success, "attach failed: {err}");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2, "expected 2 SSE JSON lines, got {out}");
    let ev1: Event = serde_json::from_str(lines[0]).unwrap();
    let ev2: Event = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(ev1.sequence, 10);
    assert_eq!(ev2.sequence, 11);

    // Test `dashboard --web` mints bootstrap code and NEVER puts it in URL.
    let (code, out, err) = run_cli(state.path(), &["--json", "dashboard", "--web"]).await;
    assert_eq!(code, ExitCode::Success, "err={err}");
    let boot: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(boot["code"], "one-time-boot-99887766");
    assert_eq!(boot["bootstrap_path"], "/v1/auth/bootstrap");
    assert!(!boot["url"].as_str().unwrap().contains("one-time-boot"));

    // Verify scope project mismatch fails locally with ExitCode::Config (3) before calling server.
    let (code, _, err) = run_cli(
        state.path(),
        &[
            "security",
            "scope",
            "create",
            "--project",
            "other",
            "--file",
            scope_file_s,
        ],
    )
    .await;
    assert_eq!(code, ExitCode::Config);
    assert!(err.contains("does not match"), "{err}");

    // Exercise the real entry points with an isolated environment and piped output.
    for (args, expected, message) in [
        (
            vec!["dashboard", "--terminal"],
            ExitCode::Dependency,
            "interactive terminal",
        ),
        (
            vec!["mcp", "serve"],
            ExitCode::Unauthorized,
            "ROOKERY_CREDENTIAL_FILE",
        ),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_rookery"))
            .args(args)
            .env_remove("ROOKERY_CREDENTIAL_FILE")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(i32::from(expected.code())));
        assert!(String::from_utf8_lossy(&output.stderr).contains(message));
    }

    // Verify `Last-Event-ID: 9` was sent on attach request.
    let reqs = server.take_requests();
    let attach_req = reqs
        .iter()
        .find(|r| r.target.ends_with("/attach"))
        .expect("attach request recorded");
    assert_eq!(
        attach_req.headers.get("last-event-id").map(String::as_str),
        Some("9")
    );
}

struct FakeStarter {
    addr: SocketAddr,
    token: String,
    starts: Arc<Mutex<u32>>,
}

impl DaemonStarter for FakeStarter {
    fn start(&self, _paths: &RookeryPaths) -> CliResult<DaemonConnection> {
        *self.starts.lock().unwrap() += 1;
        DaemonConnection::new(self.addr, self.token.clone())
    }
}

#[tokio::test]
async fn auto_start_hook_invoked_when_state_dir_has_no_running_daemon() {
    let server = MockServer::start(
        TEST_TOKEN,
        Arc::new(|_req| {
            MockReply::json(
                200,
                &ProfileList {
                    profiles: vec![sample_profile("auto-started-lab")],
                },
            )
        }),
    )
    .await;

    let empty_state = TempDir::new().unwrap();
    let starts = Arc::new(Mutex::new(0u32));
    let starter = FakeStarter {
        addr: server.addr,
        token: TEST_TOKEN.to_owned(),
        starts: Arc::clone(&starts),
    };

    let cli = Cli::try_parse_from([
        "rookery",
        "--json",
        "--state-dir",
        empty_state.path().to_str().unwrap(),
        "profiles",
        "list",
    ])
    .unwrap();
    let mut out = Vec::new();
    let mut err = Vec::new();
    let code = execute_with_starter(cli, &mut out, &mut err, &starter).await;
    assert_eq!(
        code,
        ExitCode::Success,
        "stderr={}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(*starts.lock().unwrap(), 1);
    assert!(String::from_utf8(out).unwrap().contains("auto-started-lab"));

    // Test stale `daemon.addr` (closed loopback port) triggers auto-start hook too.
    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);
    let stale_state = setup_state_dir(Some(dead_addr), TEST_TOKEN);
    let cli_stale = Cli::try_parse_from([
        "rookery",
        "--json",
        "--state-dir",
        stale_state.path().to_str().unwrap(),
        "profiles",
        "list",
    ])
    .unwrap();
    let mut out_s = Vec::new();
    let mut err_s = Vec::new();
    let code_s = execute_with_starter(cli_stale, &mut out_s, &mut err_s, &starter).await;
    assert_eq!(code_s, ExitCode::Success);
    assert_eq!(*starts.lock().unwrap(), 2);

    // A status probe must never silently start a daemon.
    let (code, _, _) = run_cli(empty_state.path(), &["daemon", "status"]).await;
    assert_eq!(code, ExitCode::DaemonUnavailable);

    // Ensure OperatorClient Debug hides the token.
    let conn = DaemonConnection::new(server.addr, TEST_TOKEN.to_owned()).unwrap();
    let client = OperatorClient::new(conn).unwrap();
    let dbg = format!("{client:?}");
    assert!(!dbg.contains(TEST_TOKEN), "Debug leaked token: {dbg}");
    assert!(dbg.contains("[REDACTED]"));

    // Confirm ApiError maps cleanly via CliError::from_api.
    let e = CliError::from_api(ApiError {
        code: ErrorCode::ApprovalRequired,
        message: "needs approval".into(),
        details: None,
    });
    assert_eq!(e.exit_code(), ExitCode::ApprovalRequired);
}
