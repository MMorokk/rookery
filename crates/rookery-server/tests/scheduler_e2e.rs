//! End-to-end scheduler integration tests driving the real daemon, SQLite store,
//! Git runtime manager, native provider adapters, and deterministic fake drivers
//! (`tests/fake-drivers`). Zero live credentials or external network calls.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use axum::{routing::get, Json, Router};
use rookery_core::{
    api::{
        operator::{
            ApprovalDecision, ApprovalView, ApprovePlanRequest, CreatePlanRequest,
            CreateRunRequest, CreateRunResponse, PlanView, ResolveApprovalRequest, RunStatus,
            StopMode, StopRunRequest,
        },
        worker::{RequestWorkerRequest, RequestWorkerResponse},
    },
    config::{
        InferenceBackend, LocalFallback, LocalModelConfig, MachineConfig, ProfileBinding,
        ProjectPolicy, RoleRouting, RoleSpec, RouteConfig, RoutingStrategy, RuntimeConfig,
        RuntimeKind, TeamPreset, TeamRouting, WorkspaceManifest, SCHEMA_VERSION,
    },
    domain::{
        catalog::MeasuredQuality,
        message::{MessageKind, MessageState, NewMessage},
        plan::{PlanReviewMode, PlanState},
        profile::VerificationStatus,
        provider::{
            Actor, BillingMode, ComplexityBand, DataPolicy, HarnessKind, ModelCapability,
            ProviderKind, QualityTier, RiskLevel,
        },
        run::{Run, RunMode, RunState},
        task::{Task, TaskState, WaitReason},
        worker::{RoleKind, Worker, WorkerState},
    },
    ids::{
        AccountRef, CommitSha, IdempotencyKey, LocalModelRef, ProcessId, ProfileName, ProjectId,
        RoleName, RouteId, RunId, RuntimeLabel, TaskId, TaskKey, TeamName, WorkerId, WorkspaceId,
    },
    routing::{binding_digest, Status as RouteStatus},
    traits::{
        runtime::{ProcessIdentity, Workspace},
        store::{
            BudgetStore, MessageStore, ProcessRecord, ProcessRecordState, RunStore,
            RuntimeRecordStore, TaskStore, WorkerStore,
        },
    },
};
use rookery_server::{DaemonOptions, DaemonState, WorkerBroker, WorkerScope};
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;

/// Create a temporary Git repository with one initial commit (`money.py`).
fn init_temp_repo(dir: &Path) -> (PathBuf, CommitSha) {
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .output()
            .expect("git command");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    run_git(&["init", "-b", "main"]);
    run_git(&["config", "user.email", "test@example.invalid"]);
    run_git(&["config", "user.name", "Rookery Test"]);
    std::fs::write(
        repo.join("money.py"),
        "def format_cents(v):\n    return ''\n",
    )
    .unwrap();
    run_git(&["add", "money.py"]);
    run_git(&["commit", "-m", "initial"]);
    let sha = run_git(&["rev-parse", "HEAD"]).trim().to_owned();
    (repo, CommitSha::new(sha).unwrap())
}

/// Locate the compiled `rookery-fake-drivers` binary from the workspace target
/// dir and copy it under the requested harness name. Falls back to an absolute
/// Python 3 script speaking the exact same protocol if `cargo test -p rookery-server`
/// was invoked without building `rookery-fake-drivers` first.
fn install_fake_driver(bin_dir: &Path, harness_name: &str) -> PathBuf {
    std::fs::create_dir_all(bin_dir).unwrap();
    let dest = bin_dir.join(harness_name);

    // Keep the compiled conformance fake for other harnesses. The Claude
    // acceptance fixture needs a task-aware fake that edits and commits its
    // disposable checkout, so use the protocol-equivalent Python driver there.
    if harness_name != "claude-code" {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(target_profile_dir) = exe.parent().and_then(|p| p.parent()) {
                let candidate = target_profile_dir.join("rookery-fake-drivers");
                if candidate.is_file() {
                    std::fs::copy(&candidate, &dest).unwrap();
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o755))
                            .unwrap();
                    }
                    return dest;
                }
            }
        }
    }

    // Fallback: self-contained python3 script with absolute interpreter path.
    let py = std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|p| p.join("python3"))
                .find(|p| p.is_file())
        })
        .expect("python3 must exist in nix-shell");

    let script = format!(
        r#"#!{py}
import json, os, subprocess, sys, urllib.error, urllib.request
from pathlib import Path

h = Path(sys.argv[0]).stem
versions = {{
    "claude-code": "2.1.337",
    "codex": "0.174.0",
    "antigravity": "1.5.21",
    "qwen-code": "0.28.7",
    "opencode": "2.5.0",
}}
if len(sys.argv) > 1 and sys.argv[1] == "--version":
    print(f"{{h}} {{versions[h]}}", flush=True)
    sys.exit(0)

mode = os.environ.get("ROOKERY_FIXTURE", "")
turn = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    try:
        v = json.loads(raw)
    except Exception:
        v = {{}}
    if h == "claude-code" and mode != "plan" and "Implement format_cents" in raw:
        Path("money.py").write_text(
            '"""Integer-only cents formatting pilot."""\n\n'
            'def format_cents(value: int) -> str:\n'
            '    sign = "-" if value < 0 else ""\n'
            '    absolute = abs(value)\n'
            '    return f"{{sign}}{{absolute // 100}}.{{absolute % 100:02d}}"\n'
        )
        subprocess.run([sys.executable, "-m", "unittest", "-v"], check=True, stdout=sys.stderr)
        subprocess.run(["git", "add", "money.py", "test_money.py"], check=True, stdout=sys.stderr)
        subprocess.run(["git", "commit", "-m", "Implement format_cents acceptance fixture"], check=True, stdout=sys.stderr)
    if h == "claude-code" and mode == "plan":
        try:
            token = Path(os.environ["ROOKERY_CREDENTIAL_FILE"]).read_text().strip()
            base = os.environ["ROOKERY_WORKER_URL"]
            get = urllib.request.Request(base + "/worker/v1/plan", headers={{"Authorization": "Bearer " + token}})
            current = json.load(urllib.request.urlopen(get))
            if current.get("revision") is not None:
                review = {{"revision": 1, "verdict": "approve", "findings": [], "clarifications": [], "alternatives": []}}
                post = urllib.request.Request(base + "/worker/v1/plan/reviews", data=json.dumps(review).encode(),
                    headers={{"Authorization": "Bearer " + token, "Content-Type": "application/json"}}, method="POST")
                urllib.request.urlopen(post, timeout=5).read()
            else:
                payload = {{
                    "based_on": 0,
                    "content": {{
                        "summary": "Implement cents formatting with exact integer arithmetic.",
                        "tasks": [{{
                            "key": "format-cents",
                            "title": "Implement format_cents",
                            "description": "Format signed integer cents as decimal currency.",
                            "deliverables": ["money.py"],
                            "acceptance_checks": ["standard-library fixture tests pass"],
                            "depends_on": [],
                            "complexity": "simple",
                            "risk": "low",
                            "required_capabilities": ["edit"],
                            "file_boundaries": ["money.py"]
                        }}],
                        "assumptions": [], "risks": [], "alternatives": [],
                        "required_reviews": [], "verification": ["python3 -m unittest -v"],
                        "rollback": ["revert the implementation commit"],
                        "estimated_workload": "one small implementation task"
                    }}
                }}
                body = json.dumps(payload).encode()
                post = urllib.request.Request(base + "/worker/v1/plan/revisions", data=body,
                    headers={{"Authorization": "Bearer " + token, "Content-Type": "application/json"}}, method="POST")
                urllib.request.urlopen(post).read()
        except urllib.error.HTTPError as error:
            if error.code != 403:
                raise
    if h == "codex":
        rid = v.get("id")
        method = v.get("method")
        if method == "initialize":
            print(json.dumps({{"id": rid, "result": {{"userAgent": "fixture"}}}}), flush=True)
            continue
        if method == "initialized":
            continue
        if method in ("thread/start", "thread/resume"):
            p = v.get("params", {{}})
            print(json.dumps({{"id": rid, "result": {{"thread": {{"id": "fixture"}}, "cwd": p.get("cwd"), "model": p.get("model"), "sandbox": {{"type": "readOnly"}}, "approvalPolicy": "on-request"}}}}), flush=True)
            continue
        if method == "turn/start":
            print(json.dumps({{"id": rid, "result": {{"turn": {{"id": "t"}}}}}}), flush=True)
        elif method == "turn/interrupt":
            print(json.dumps({{"method": "turn/completed", "params": {{"turn": {{"status": "interrupted"}}}}}}), flush=True)
            continue
        elif method is None and rid == 77:
            assert v["result"]["decision"] == "decline"
            print(json.dumps({{"method": "turn/completed", "params": {{"turn": {{"status": "completed"}}}}}}), flush=True)
            continue
    if mode == "crash":
        sys.exit(13)
    if mode in ("quota", "auth"):
        msg = "quota exhausted" if mode == "quota" else "authentication required"
        if h == "codex":
            print(json.dumps({{"method": "turn/completed", "params": {{"turn": {{"status": "failed", "error": {{"message": msg}}}}}}}}), flush=True)
        else:
            print(json.dumps({{"type": "error", "error": {{"message": msg}}}}), flush=True)
        sys.exit(0)
    if mode == "approval" and h == "codex":
        print(json.dumps({{"id": 77, "method": "item/commandExecution/requestApproval", "params": {{"threadId": "fixture", "turnId": "t", "command": "example"}}}}), flush=True)
        continue
    if mode == "hold":
        continue
    turn += 1
    if h == "codex":
        print(json.dumps({{"method": "item/agentMessage/delta", "params": {{"delta": "ok"}}}}), flush=True)
        print(json.dumps({{"method": "turn/completed", "params": {{"turn": {{"status": "completed"}}}}}}), flush=True)
    else:
        print(json.dumps({{"type": "system", "subtype": "init", "session_id": "fixture"}}), flush=True)
        print(json.dumps({{"type": "assistant", "message": {{"content": [{{"type": "text", "text": "ok"}}]}}}}), flush=True)
        print(json.dumps({{"type": "result", "subtype": "success", "usage": {{"input_tokens": 2}}}}), flush=True)
"#,
        py = py.display()
    );
    std::fs::write(&dest, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    dest
}

async fn start_fake_ollama(model_tag: &str) -> (String, tokio::task::JoinHandle<()>) {
    let tag = model_tag.to_owned();
    let app = Router::new().route(
        "/api/tags",
        get(move || {
            let tag = tag.clone();
            async move { Json(json!({ "models": [{ "name": tag }] })) }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

async fn mark_routes_verified(state: &DaemonState) {
    let now = state.clock.now();
    let machine = state.config.read().await.machine.clone();
    for rid in machine.model_routes.keys() {
        let digest = binding_digest(&machine, rid).unwrap();
        state
            .set_route_status(
                rid.clone(),
                RouteStatus {
                    binding: digest,
                    verification: VerificationStatus::Verified {
                        at: now,
                        evidence: "fake-driver-verified".into(),
                    },
                    ready: true,
                    quality: MeasuredQuality {
                        samples: 3,
                        success_permille: 1000,
                        tool_reliability_permille: 1000,
                        last_validated: now,
                    },
                    latency_ms: Some(50),
                    pressure_permille: 0,
                    quota: None,
                },
            )
            .await;
    }
}

fn build_single_harness_config(
    repo: PathBuf,
    harness: HarnessKind,
    provider: ProviderKind,
    executable: PathBuf,
    max_agents: u32,
    max_restarts: u32,
    local_endpoint: Option<String>,
) -> (MachineConfig, WorkspaceManifest) {
    let project = ProjectId::new("demo").unwrap();
    let team = TeamName::new("feature").unwrap();
    let rt_lbl = RuntimeLabel::new("native-attended").unwrap();
    let prof = ProfileName::new("worker-prof").unwrap();
    let route = RouteId::new("worker-route").unwrap();

    let mut runtimes = BTreeMap::new();
    runtimes.insert(
        rt_lbl.clone(),
        RuntimeConfig {
            kind: RuntimeKind::Native,
            attended: true,
            image: None,
            engine: None,
            launcher: None,
            env_allowlist: vec!["PATH".into(), "ROOKERY_FIXTURE".into()],
        },
    );

    let mut local_models = BTreeMap::new();
    let (account_ref, model_ref, model_id, billing_mode, data_policy) =
        if provider == ProviderKind::Local {
            let mref = LocalModelRef::new("qwen-small").unwrap();
            local_models.insert(
                mref.clone(),
                LocalModelConfig {
                    backend: InferenceBackend::Ollama,
                    model: "qwen3.5:9b".into(),
                    endpoint: local_endpoint.expect("local endpoint"),
                    local_inference_only: true,
                    max_concurrent: 1,
                    max_context_tokens: 8192,
                    capabilities: BTreeSet::from([
                        ModelCapability::Read,
                        ModelCapability::Edit,
                        ModelCapability::Review,
                        ModelCapability::Coordinate,
                        ModelCapability::Message,
                    ]),
                    allowed_projects: vec![project.clone()],
                    fallback: LocalFallback::Pause,
                },
            );
            (
                None,
                Some(mref),
                None,
                BillingMode::Local,
                DataPolicy::LocalOnly,
            )
        } else {
            (
                Some(AccountRef::new("acct-1").unwrap()),
                None,
                Some("model-1".into()),
                BillingMode::Subscription,
                DataPolicy::Hybrid,
            )
        };

    let mut bindings = BTreeMap::new();
    bindings.insert(
        prof.clone(),
        ProfileBinding {
            provider,
            harness,
            runtime: rt_lbl,
            account_ref,
            model_ref: model_ref.clone(),
            default_route: Some(route.clone()),
            executable: Some(executable),
            usage_cap: None,
        },
    );

    let mut model_routes = BTreeMap::new();
    model_routes.insert(
        route.clone(),
        RouteConfig {
            profile: prof.clone(),
            model_id,
            model_ref,
            tier: QualityTier::Standard,
            billing_mode,
            relative_cost: Some(10),
            verified: false,
            capabilities: BTreeSet::from([
                ModelCapability::Read,
                ModelCapability::Edit,
                ModelCapability::Review,
                ModelCapability::Coordinate,
                ModelCapability::Message,
            ]),
            context_limit: Some(64_000),
            api_price: None,
            task_family_tiers: BTreeMap::new(),
            allowed_projects: Vec::new(),
        },
    );

    let policy = ProjectPolicy {
        allowed_profiles: vec![prof.clone()],
        allowed_routes: vec![route.clone()],
        max_agents,
        max_minutes: 30,
        max_code_review_rounds: 2,
        max_plan_review_rounds: 2,
        max_plan_review_seconds: 300,
        plan_approval: Default::default(),
        max_restarts_per_worker: max_restarts,
        allowed_billing_modes: if data_policy == DataPolicy::LocalOnly {
            vec![BillingMode::Local]
        } else {
            vec![BillingMode::Subscription, BillingMode::Local]
        },
        max_estimated_api_usd_micros: 0,
        allow_auto_model_escalation: false,
        data_policy,
        allow_push: false,
        allow_deploy: false,
        allow_cybersecurity: false,
        repository: Some(repo),
        resilience: None,
    };

    let mut m_projects = BTreeMap::new();
    m_projects.insert(project.clone(), policy.clone());
    let mut w_projects = BTreeMap::new();
    let mut manifest_policy = policy;
    manifest_policy.repository = None;
    w_projects.insert(project, manifest_policy);

    let mut roles = BTreeMap::new();
    roles.insert(
        RoleName::new("developer").unwrap(),
        RoleSpec {
            role: RoleKind::Developer,
            profile: Some(prof.clone()),
            routing: RoleRouting::Fixed,
            route: Some(route.clone()),
            candidate_routes: Vec::new(),
        },
    );

    let mut teams = BTreeMap::new();
    teams.insert(
        team,
        TeamPreset {
            description: Some("e2e team".into()),
            roles,
            routing: Some(TeamRouting {
                strategy: RoutingStrategy::CostFirst,
                allowed_routes: vec![route],
                max_escalations_per_task: 1,
                classifier: Default::default(),
                min_tier_simple: QualityTier::Economy,
                min_tier_moderate: QualityTier::Standard,
                min_tier_complex: QualityTier::Standard,
                min_tier_critical: QualityTier::Standard,
            }),
            plan_review: None,
            security: None,
            efficiency: None,
        },
    );

    (
        MachineConfig {
            schema_version: SCHEMA_VERSION,
            daemon: Default::default(),
            bindings,
            runtimes,
            local_models,
            model_routes,
            projects: m_projects,
            account_pools: BTreeMap::new(),
        },
        WorkspaceManifest {
            schema_version: SCHEMA_VERSION,
            projects: w_projects,
            teams,
        },
    )
}

async fn wait_for<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for expected daemon state"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test]
async fn e2e_claude_fake_driver_completes_task_and_records_usage() {
    let dir = TempDir::new().unwrap();
    let (repo, _head) = init_temp_repo(dir.path());
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/acceptance/format_cents/test_money.py"
        ),
        repo.join("test_money.py"),
    )
    .unwrap();
    let fixture_commit = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["add", "test_money.py"])
        .status()
        .expect("stage fixture test");
    assert!(fixture_commit.success());
    let fixture_commit = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-m", "Add format_cents acceptance tests"])
        .status()
        .expect("commit fixture test");
    assert!(fixture_commit.success());
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        2,
        1,
        None,
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    let running = state
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    // 1. Verify route through the Operator API using the real fake-driver --version probe!
    let ver = client
        .post(format!(
            "{}/v1/catalog/routes/worker-route/verify",
            running.operator_url()
        ))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(ver.status(), 200);
    let ver_json: serde_json::Value = ver.json().await.unwrap();
    assert_eq!(ver_json["status"]["state"], "failed", "{ver_json}");
    let attested = client
        .post(format!(
            "{}/v1/catalog/routes/worker-route/verify?attest_calibration=true",
            running.operator_url()
        ))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(attested.status(), 200);
    let attested_json: serde_json::Value = attested.json().await.unwrap();
    assert_eq!(
        attested_json["status"]["state"], "verified",
        "{attested_json}"
    );

    // 2. Dry run creates no runs in the store.
    let dry = client
        .post(format!("{}/v1/runs", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreateRunRequest {
            project: ProjectId::new("demo").unwrap(),
            team: Some(TeamName::new("feature").unwrap()),
            profile: None,
            goal: Some("Implement format_cents".into()),
            plan_id: None,
            mode: RunMode::Standard,
            scope: None,
            plan_review: None,
            dry_run: true,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dry.status(), 200);
    let dry_resp: CreateRunResponse = dry.json().await.unwrap();
    assert!(matches!(dry_resp, CreateRunResponse::DryRun { .. }));

    // 3. Real run dispatches fake claude-code and completes!
    let create = client
        .post(format!("{}/v1/runs", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreateRunRequest {
            project: ProjectId::new("demo").unwrap(),
            team: Some(TeamName::new("feature").unwrap()),
            profile: None,
            goal: Some("Implement format_cents".into()),
            plan_id: None,
            mode: RunMode::Standard,
            scope: None,
            plan_review: None,
            dry_run: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), 200);
    let CreateRunResponse::Created { run } = create.json().await.unwrap() else {
        panic!("expected Created");
    };

    wait_for(Duration::from_secs(10), || async {
        running.state.store.get_run(run.id).await.is_ok_and(|r| {
            matches!(
                r.state,
                RunState::Completed | RunState::Failed | RunState::Paused
            )
        })
    })
    .await;
    let completed_run = running.state.store.get_run(run.id).await.unwrap();
    assert_eq!(completed_run.state, RunState::Completed);

    let usage = running.state.store.list_usage(run.id).await.unwrap();
    assert!(!usage.is_empty(), "expected recorded usage");
    assert_eq!(usage[0].input_tokens, Some(2));

    let status_resp: RunStatus = client
        .get(format!("{}/v1/runs/{}", running.operator_url(), run.id))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status_resp.run.state, RunState::Completed);
    assert_eq!(status_resp.tasks.len(), 1);
    assert_eq!(status_resp.tasks[0].state, TaskState::Complete);

    // The fake worker performed the requested edit and committed it in its
    // daemon-managed checkout. Verify the commit and execute its tests there.
    let worker = status_resp.workers.first().expect("run has a worker");
    let workspace_id = worker.workspace.expect("worker has a workspace");
    let workspace = running
        .state
        .store
        .get_workspace(workspace_id)
        .await
        .unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .arg("-C")
            .arg(&workspace.root)
            .args(args)
            .output()
            .expect("git command");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let committed_files = git(&["show", "--format=", "--name-only", "HEAD"]);
    assert!(committed_files.lines().any(|line| line == "money.py"));
    // The operator supplied the acceptance tests in the base commit.
    assert!(git(&["diff", "HEAD^", "HEAD", "--", "test_money.py"]).is_empty());
    assert_eq!(
        git(&["show", "HEAD:test_money.py"]),
        include_str!("../../../tests/acceptance/format_cents/test_money.py")
    );
    let test_output = Command::new("python3")
        .args(["-m", "unittest", "-v"])
        .current_dir(&workspace.root)
        .output()
        .expect("run fixture tests in worker checkout");
    assert!(
        test_output.status.success(),
        "fixture tests failed: {}{}",
        String::from_utf8_lossy(&test_output.stdout),
        String::from_utf8_lossy(&test_output.stderr)
    );

    running.shutdown().await;
}

#[tokio::test]
async fn e2e_planner_worker_submits_approved_plan_then_writer_runs() {
    planned_fixture(PlanReviewMode::Off).await;
}

#[tokio::test]
async fn e2e_independent_review_precedes_approval_and_writer_dispatch() {
    planned_fixture(PlanReviewMode::On).await;
}

async fn planned_fixture(mode: PlanReviewMode) {
    let dir = TempDir::new().unwrap();
    let (repo, _) = init_temp_repo(dir.path());
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/acceptance/format_cents/test_money.py"
        ),
        repo.join("test_money.py"),
    )
    .unwrap();
    for args in [
        ["add", "test_money.py"].as_slice(),
        ["commit", "-m", "Add format_cents acceptance tests"].as_slice(),
    ] {
        let output = Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .output()
            .expect("git command");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    let (mut machine, mut manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        3,
        1,
        None,
    );
    let team = manifest
        .teams
        .get_mut(&TeamName::new("feature").unwrap())
        .expect("feature team");
    team.roles.insert(
        RoleName::new("lead").unwrap(),
        RoleSpec {
            role: RoleKind::Coordinator,
            profile: Some(ProfileName::new("worker-prof").unwrap()),
            routing: RoleRouting::Fixed,
            route: Some(RouteId::new("worker-route").unwrap()),
            candidate_routes: Vec::new(),
        },
    );

    if mode == PlanReviewMode::On {
        let reviewer = ProfileName::new("review-prof").unwrap();
        let route = RouteId::new("review-route").unwrap();
        let mut binding = machine.bindings.values().next().unwrap().clone();
        binding.account_ref = Some(AccountRef::new("review-account").unwrap());
        binding.default_route = Some(route.clone());
        machine.bindings.insert(reviewer.clone(), binding);
        let mut model = machine.model_routes.values().next().unwrap().clone();
        model.model_id = Some("independent-review-model".into());
        model.profile = reviewer.clone();
        machine.model_routes.insert(route.clone(), model);
        for project in machine
            .projects
            .values_mut()
            .chain(manifest.projects.values_mut())
        {
            project.allowed_profiles.push(reviewer.clone());
            project.allowed_routes.push(route.clone());
        }
        team.routing
            .as_mut()
            .unwrap()
            .allowed_routes
            .push(route.clone());
        team.plan_review = Some(rookery_core::config::PlanReviewConfig {
            mode,
            candidate_routes: vec![route],
            ..Default::default()
        });
    }

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "plan")
        .await;
    let running = state
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    let verified = client
        .post(format!(
            "{}/v1/catalog/routes/worker-route/verify?attest_calibration=true",
            running.operator_url()
        ))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(verified.status(), 200);
    let verified_json: serde_json::Value = verified.json().await.unwrap();
    assert_eq!(
        verified_json["status"]["state"], "verified",
        "{verified_json}"
    );

    if mode == PlanReviewMode::On {
        let result = client
            .post(format!(
                "{}/v1/catalog/routes/review-route/verify?attest_calibration=true",
                running.operator_url()
            ))
            .header("authorization", &auth)
            .send()
            .await
            .unwrap();
        assert_eq!(result.status(), 200);
    }

    let created = client
        .post(format!("{}/v1/plans", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreatePlanRequest {
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            goal: "Implement format_cents".into(),
            constraints: vec!["Use integer arithmetic".into()],
            plan_review: Some(mode),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    let initial: PlanView = created.json().await.unwrap();
    let plan_id = initial.plan.id;

    let mut ready: Option<PlanView> = None;
    for _ in 0..200 {
        let response = client
            .get(format!("{}/v1/plans/{plan_id}", running.operator_url()))
            .header("authorization", &auth)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let view: PlanView = response.json().await.unwrap();
        if view.plan.state == PlanState::Ready {
            ready = Some(view);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ready = ready.expect("planner worker should submit a plan revision and reach Ready");
    assert_eq!(ready.revisions.len(), 1);
    assert_eq!(
        ready.plan.review_rounds,
        u32::from(mode == PlanReviewMode::On)
    );
    assert_eq!(
        ready.revisions[0].basis.constraints,
        ["Use integer arithmetic"]
    );
    let revision = ready.plan.current_revision;
    let approved = client
        .post(format!(
            "{}/v1/plans/{plan_id}/approve",
            running.operator_url()
        ))
        .header("authorization", &auth)
        .json(&ApprovePlanRequest { revision })
        .send()
        .await
        .unwrap();
    assert_eq!(approved.status(), 200);
    let approval: ApprovalView = approved.json().await.unwrap();
    assert_eq!(
        approval.approval.state,
        rookery_core::domain::approval::ApprovalState::Granted
    );
    running.state.scheduler.clear_worker_env().await;

    let created_run = client
        .post(format!("{}/v1/runs", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreateRunRequest {
            project: ProjectId::new("demo").unwrap(),
            team: Some(TeamName::new("feature").unwrap()),
            profile: None,
            goal: None,
            plan_id: Some(plan_id),
            mode: RunMode::Standard,
            scope: None,
            plan_review: Some(mode),
            dry_run: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(created_run.status(), 200);
    let CreateRunResponse::Created { run } = created_run.json().await.unwrap() else {
        panic!("expected a plan-backed run");
    };
    wait_for(Duration::from_secs(10), || async {
        running
            .state
            .store
            .get_run(run.id)
            .await
            .is_ok_and(|r| matches!(r.state, RunState::Completed | RunState::Failed))
    })
    .await;
    let status: RunStatus = client
        .get(format!("{}/v1/runs/{}", running.operator_url(), run.id))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status.run.state, RunState::Completed, "{status:?}");
    assert_eq!(status.tasks.len(), 1);
    assert_eq!(
        status.tasks[0].plan_task,
        Some(TaskKey::new("format-cents").unwrap())
    );
    assert_eq!(status.tasks[0].state, TaskState::Complete);
    assert!(status
        .workers
        .iter()
        .any(|worker| worker.role_kind == RoleKind::Developer));
    let writer = status
        .workers
        .iter()
        .find(|worker| worker.role_kind == RoleKind::Developer)
        .expect("approved plan dispatched its writer");
    let writer_workspace = running
        .state
        .store
        .get_workspace(writer.workspace.expect("writer workspace"))
        .await
        .unwrap();
    let test_output = Command::new("python3")
        .args(["-m", "unittest", "-v"])
        .current_dir(&writer_workspace.root)
        .output()
        .expect("run format_cents acceptance tests");
    assert!(
        test_output.status.success(),
        "format_cents tests failed: {}{}",
        String::from_utf8_lossy(&test_output.stdout),
        String::from_utf8_lossy(&test_output.stderr)
    );

    running.shutdown().await;
}

#[tokio::test]
async fn e2e_codex_approval_request_resolved_by_operator() {
    let dir = TempDir::new().unwrap();
    let (repo, _) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "codex");
    let (machine, mut manifest) = build_single_harness_config(
        repo,
        HarnessKind::Codex,
        ProviderKind::Codex,
        bin,
        2,
        1,
        None,
    );
    // Fake codex returns `sandbox: readOnly`, which matches a read-only Reviewer role.
    if let Some(team) = manifest.teams.get_mut(&TeamName::new("feature").unwrap()) {
        if let Some(role) = team.roles.get_mut(&RoleName::new("developer").unwrap()) {
            role.role = RoleKind::Reviewer;
        }
    }

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;
    state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "approval")
        .await;

    let running = state
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    let CreateRunResponse::Created { run } = client
        .post(format!("{}/v1/runs", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreateRunRequest {
            project: ProjectId::new("demo").unwrap(),
            team: Some(TeamName::new("feature").unwrap()),
            profile: None,
            goal: Some("Run command needing approval".into()),
            plan_id: None,
            mode: RunMode::Standard,
            scope: None,
            plan_review: None,
            dry_run: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };

    // Wait for Codex approval request to surface in the approval queue.
    wait_for(Duration::from_secs(10), || async {
        let st: RunStatus = client
            .get(format!("{}/v1/runs/{}", running.operator_url(), run.id))
            .header("authorization", &auth)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        !st.pending_approvals.is_empty()
            && st
                .tasks
                .first()
                .is_some_and(|t| t.state == TaskState::Waiting(WaitReason::Approval))
    })
    .await;

    let st: RunStatus = client
        .get(format!("{}/v1/runs/{}", running.operator_url(), run.id))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let approval_id = st.pending_approvals[0].id;

    // Operator denies the command execution -> fake codex verifies decision == "decline" and finishes turn.
    let resolve = client
        .post(format!(
            "{}/v1/approvals/{}/resolve",
            running.operator_url(),
            approval_id
        ))
        .header("authorization", &auth)
        .json(&ResolveApprovalRequest {
            decision: ApprovalDecision::Deny,
            reason: Some("not permitted by policy".into()),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resolve.status(), 200);

    wait_for(Duration::from_secs(10), || async {
        running
            .state
            .store
            .get_run(run.id)
            .await
            .is_ok_and(|r| r.state == RunState::Completed)
    })
    .await;

    running.shutdown().await;
}

#[tokio::test]
async fn e2e_quota_exhaustion_pauses_without_fallback() {
    let dir = TempDir::new().unwrap();
    let (repo, _) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        2,
        1,
        None,
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;
    state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "quota")
        .await;

    let running = state
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    let CreateRunResponse::Created { run } = client
        .post(format!("{}/v1/runs", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreateRunRequest {
            project: ProjectId::new("demo").unwrap(),
            team: Some(TeamName::new("feature").unwrap()),
            profile: None,
            goal: Some("Hit quota".into()),
            plan_id: None,
            mode: RunMode::Standard,
            scope: None,
            plan_review: None,
            dry_run: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };

    wait_for(Duration::from_secs(10), || async {
        running
            .state
            .store
            .list_tasks(run.id)
            .await
            .is_ok_and(|tasks| {
                tasks
                    .first()
                    .is_some_and(|t| t.state == TaskState::Waiting(WaitReason::Quota))
            })
    })
    .await;

    // Must not spawn a second worker or rotate accounts.
    let workers = running.state.store.list_workers(run.id).await.unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].state, WorkerState::Paused);

    running.shutdown().await;
}

#[tokio::test]
async fn e2e_crash_triggers_bounded_single_replacement() {
    let dir = TempDir::new().unwrap();
    let (repo, _) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        2,
        1,
        None,
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;
    state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "crash")
        .await;

    let running = state
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    let CreateRunResponse::Created { run } = client
        .post(format!("{}/v1/runs", running.operator_url()))
        .header("authorization", &auth)
        .json(&CreateRunRequest {
            project: ProjectId::new("demo").unwrap(),
            team: Some(TeamName::new("feature").unwrap()),
            profile: None,
            goal: Some("Crash and recover once".into()),
            plan_id: None,
            mode: RunMode::Standard,
            scope: None,
            plan_review: None,
            dry_run: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };

    wait_for(Duration::from_secs(10), || async {
        running
            .state
            .store
            .get_run(run.id)
            .await
            .is_ok_and(|r| r.state == RunState::Failed)
    })
    .await;

    let tasks = running.state.store.list_tasks(run.id).await.unwrap();
    assert_eq!(tasks[0].state, TaskState::Failed);
    // 1 initial attempt + 1 bounded restart replacement = 2 attempts total.
    assert_eq!(tasks[0].attempts, 2);
    let workers = running.state.store.list_workers(run.id).await.unwrap();
    assert_eq!(workers.len(), 2);

    running.shutdown().await;
}

#[tokio::test]
async fn e2e_local_inference_saturation_queues_without_cloud_fallback() {
    let dir = TempDir::new().unwrap();
    let (repo, head) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "qwen-code");
    let (ollama_url, ollama_task) = start_fake_ollama("qwen3.5:9b").await;
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::QwenCode,
        ProviderKind::Local,
        bin,
        4,
        1,
        Some(ollama_url),
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;

    // Hold the first local turn so the 1-slot local pool is saturated when task 2 is evaluated.
    state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "hold")
        .await;

    let now = state.clock.now();
    let run_id = RunId::new();
    state
        .store
        .insert_run(&Run {
            id: run_id,
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            mode: RunMode::Standard,
            goal: Some("Two local tasks".into()),
            plan_id: None,
            plan_review: PlanReviewMode::Off,
            scope: None,
            base_commit: Some(head),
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

    let t1 = Task {
        id: TaskId::new(),
        run_id,
        plan_task: None,
        title: "Local task 1".into(),
        description: "First local task".into(),
        acceptance: Vec::new(),
        complexity: ComplexityBand::Simple,
        risk: RiskLevel::Low,
        family: None,
        required_capabilities: BTreeSet::new(),
        depends_on: Vec::new(),
        state: TaskState::Queued,
        assigned_worker: None,
        route: None,
        attempts: 0,
        escalations: 0,
        created_at: now,
        updated_at: now,
        generation: 0,
        criteria: Vec::new(),
    };
    let mut t2 = t1.clone();
    t2.id = TaskId::new();
    t2.title = "Local task 2".into();
    state
        .store
        .insert_tasks(&[t1.clone(), t2.clone()])
        .await
        .unwrap();

    // Dispatch: t1 takes the single local inference slot; t2 MUST wait in LocalCompute (no cloud fallback!).
    state.scheduler.dispatch_run(run_id).await.unwrap();

    let after_t1 = state.store.get_task(t1.id).await.unwrap();
    let after_t2 = state.store.get_task(t2.id).await.unwrap();
    assert_eq!(after_t1.state, TaskState::Running);
    assert_eq!(after_t2.state, TaskState::Waiting(WaitReason::LocalCompute));
    assert!(after_t2.route.is_none());

    // Stop run cleanly so no held process leaks.
    let _ = state
        .scheduler
        .stop_run(run_id, StopMode::StopWorkers)
        .await
        .unwrap();
    ollama_task.abort();
}

#[tokio::test]
async fn e2e_dynamic_spawning_and_pause_stop_patch_retention() {
    let dir = TempDir::new().unwrap();
    let (repo, head) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    // max_agents = 2: 1 existing coordinator + 1 dynamically spawned developer, 2nd spawn denied!
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        2,
        1,
        None,
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;
    state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "hold")
        .await;

    let now = state.clock.now();
    let run_id = RunId::new();
    let lead_id = WorkerId::new();
    state
        .store
        .insert_run(&Run {
            id: run_id,
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            mode: RunMode::Standard,
            goal: Some("Dynamic spawn test".into()),
            plan_id: None,
            plan_review: PlanReviewMode::Off,
            scope: None,
            base_commit: Some(head),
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
    state
        .store
        .insert_worker(&Worker {
            id: lead_id,
            run_id,
            role: RoleName::new("lead").unwrap(),
            role_kind: RoleKind::Coordinator,
            profile: ProfileName::new("worker-prof").unwrap(),
            route: Some(RouteId::new("worker-route").unwrap()),
            provider: ProviderKind::Claude,
            harness: HarnessKind::ClaudeCode,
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

    let lead_scope = WorkerScope {
        run_id,
        worker_id: lead_id,
        task_id: None,
        plan_id: None,
        role: RoleName::new("lead").unwrap(),
        role_kind: RoleKind::Coordinator,
        profile: ProfileName::new("worker-prof").unwrap(),
        route: Some(RouteId::new("worker-route").unwrap()),
    };
    let broker = WorkerBroker::new(state.clone());

    // First dynamic spawn succeeds (active workers 1 -> 2, within max_agents=2).
    let spawned = broker
        .request_worker(
            &lead_scope,
            RequestWorkerRequest {
                role: RoleName::new("developer").unwrap(),
                profile: None,
                task: "Implement money.py".into(),
                reason: "Need implementation worker".into(),
            },
        )
        .await
        .unwrap();
    let RequestWorkerResponse::Spawned { worker_id, .. } = spawned else {
        panic!("expected Spawned, got {spawned:?}");
    };

    // Second dynamic spawn exceeds max_agents=2 -> Denied by policy!
    let denied = broker
        .request_worker(
            &lead_scope,
            RequestWorkerRequest {
                role: RoleName::new("developer").unwrap(),
                profile: None,
                task: "Extra worker".into(),
                reason: "Over limit".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(denied, RequestWorkerResponse::Denied { .. }),
        "{denied:?}"
    );

    // Modify tracked file in the spawned worker's checkout to verify patch retention on cancel + cleanup.
    let worker_rec = state.store.get_worker(worker_id).await.unwrap();
    let ws = state
        .store
        .get_workspace(worker_rec.workspace.unwrap())
        .await
        .unwrap();
    std::fs::write(
        ws.root.join("money.py"),
        "def format_cents(v):\n    return f'{v/100:.2f}'\n",
    )
    .unwrap();

    // Pause -> Stop (StopWorkers) -> Cleanup preserves patch!
    let running = state
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    let p = client
        .post(format!("{}/v1/runs/{run_id}/pause", running.operator_url()))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap();
    assert_eq!(p.status(), 200);

    let s = client
        .post(format!("{}/v1/runs/{run_id}/stop", running.operator_url()))
        .header("authorization", &auth)
        .json(&StopRunRequest {
            mode: StopMode::StopWorkers,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(s.status(), 200);
    assert_eq!(
        running.state.store.get_run(run_id).await.unwrap().state,
        RunState::Canceled
    );

    let c: rookery_core::api::operator::CleanupResponse = client
        .post(format!(
            "{}/v1/runs/{run_id}/cleanup",
            running.operator_url()
        ))
        .header("authorization", &auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c.removed, 1);
    assert_eq!(c.preserved_patches.len(), 1);
    assert!(Path::new(&c.preserved_patches[0]).is_file());

    running.shutdown().await;
}

#[tokio::test]
async fn e2e_restart_reconciliation_marks_interrupted_and_requeues_messages() {
    let dir = TempDir::new().unwrap();
    let state_dir = dir.path().join("state");

    let run_id = RunId::new();
    let worker_id = WorkerId::new();
    let task_id = TaskId::new();
    let msg_id;

    {
        let opts = DaemonOptions::new(&state_dir);
        let state = DaemonState::open(opts).await.unwrap();
        let now = state.clock.now();

        state
            .store
            .insert_run(&Run {
                id: run_id,
                project: ProjectId::new("demo").unwrap(),
                team: TeamName::new("feature").unwrap(),
                mode: RunMode::Standard,
                goal: Some("Interrupted run".into()),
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

        let ws_id = WorkspaceId::new();
        state
            .store
            .upsert_workspace(&Workspace {
                id: ws_id,
                run_id,
                worker_id,
                runtime: RuntimeLabel::new("native-attended").unwrap(),
                kind: RuntimeKind::Native,
                root: dir.path().join("ws"),
                branch: None,
                base_commit: CommitSha::new("0000000000000000000000000000000000000000").unwrap(),
                temp_dir: dir.path().join("tmp"),
                config_dir: dir.path().join("cfg"),
                read_only: false,
                created_at: now,
            })
            .await
            .unwrap();

        state
            .store
            .insert_tasks(&[Task {
                id: task_id,
                run_id,
                plan_task: None,
                title: "recover interrupted assignment".into(),
                description: "resume after daemon restart".into(),
                acceptance: Vec::new(),
                complexity: ComplexityBand::Simple,
                risk: RiskLevel::Low,
                family: None,
                required_capabilities: BTreeSet::new(),
                depends_on: Vec::new(),
                state: TaskState::Running,
                assigned_worker: Some(worker_id),
                route: None,
                attempts: 1,
                escalations: 0,
                created_at: now,
                updated_at: now,
                generation: 0,
                criteria: Vec::new(),
            }])
            .await
            .unwrap();
        state
            .store
            .insert_worker(&Worker {
                id: worker_id,
                run_id,
                role: RoleName::new("developer").unwrap(),
                role_kind: RoleKind::Developer,
                profile: ProfileName::new("worker-prof").unwrap(),
                route: None,
                provider: ProviderKind::Claude,
                harness: HarnessKind::ClaudeCode,
                task_id: Some(task_id),
                state: WorkerState::Busy,
                session_id: None,
                workspace: Some(ws_id),
                process: None,
                restarts: 0,
                observed_identity: None,
                last_activity: Some(now),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();

        // Persist a running process with a definitely-gone PID/start_marker.
        state
            .store
            .insert_process(&ProcessRecord {
                id: ProcessId::new(),
                worker_id,
                workspace_id: ws_id,
                identity: ProcessIdentity {
                    kind: RuntimeKind::Native,
                    pid: Some(999_999_999),
                    start_marker: Some("stale-marker".into()),
                    instance_id: None,
                    group_id: Some(999_999_999),
                },
                state: ProcessRecordState::Running,
                launch_key: "launch-before-crash".into(),
                started_at: now,
            })
            .await
            .unwrap();

        // Enqueue and mark Delivered (unacked) before crash.
        let (msg, _) = state
            .store
            .enqueue_message(
                &NewMessage {
                    run_id,
                    sender: Actor::Operator,
                    recipient: worker_id,
                    task_id: None,
                    correlation_id: None,
                    idempotency_key: IdempotencyKey("k-requeue".into()),
                    kind: MessageKind::Operator,
                    body: "Please finish after restart".into(),
                },
                now,
            )
            .await
            .unwrap();
        msg_id = msg.id;
        state
            .store
            .transition_message(msg.id, MessageState::Pending, MessageState::Delivered, now)
            .await
            .unwrap();
        // Drop `state` (releasing daemon.lock) to simulate crash/restart.
    }

    // Reopen fresh DaemonState and reconcile!
    let mut options = DaemonOptions::new(&state_dir);
    let (repo, _) = init_temp_repo(dir.path());
    (options.machine, options.manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        install_fake_driver(&dir.path().join("bin"), "claude-code"),
        2,
        1,
        None,
    );
    let reopened = DaemonState::open(options).await.unwrap();
    let report = reopened.reconcile_on_startup().await.unwrap();
    assert_eq!(report.processes_checked, 1);
    assert_eq!(report.processes_marked_exited, 1);
    assert_eq!(report.runs_interrupted, 1);
    assert_eq!(report.messages_requeued, 1);

    assert_eq!(
        reopened.store.get_run(run_id).await.unwrap().state,
        RunState::Interrupted
    );
    let recovered_task = reopened.store.list_tasks(run_id).await.unwrap().remove(0);
    assert_eq!(recovered_task.state, TaskState::Queued);
    assert!(recovered_task.assigned_worker.is_none());
    let msg_after = reopened.store.get_message(msg_id).await.unwrap();
    assert_eq!(msg_after.state, MessageState::Pending);
    assert!(
        msg_after.sequence > 1,
        "requeued message must advance cursor sequence"
    );
}

#[tokio::test]
async fn e2e_dag_cycle_rejected_and_dependency_order_enforced() {
    let dir = TempDir::new().unwrap();
    let (repo, head) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        2,
        1,
        None,
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;

    let now = state.clock.now();
    let run_id = RunId::new();
    let id_a = TaskId::new();
    let id_b = TaskId::new();

    // 1. Cycle detection rejects A <-> B.
    let cyclic_a = Task {
        id: id_a,
        run_id,
        plan_task: None,
        title: "A".into(),
        description: "A".into(),
        acceptance: Vec::new(),
        complexity: ComplexityBand::Simple,
        risk: RiskLevel::Low,
        family: None,
        required_capabilities: BTreeSet::new(),
        depends_on: vec![id_b],
        state: TaskState::Queued,
        assigned_worker: None,
        route: None,
        attempts: 0,
        escalations: 0,
        created_at: now,
        updated_at: now,
        generation: 0,
        criteria: Vec::new(),
    };
    let mut cyclic_b = cyclic_a.clone();
    cyclic_b.id = id_b;
    cyclic_b.title = "B".into();
    cyclic_b.depends_on = vec![id_a];
    assert!(rookery_server::Scheduler::validate_task_dag(&[cyclic_a, cyclic_b]).is_err());

    // 2. Acyclic A -> B executes A first, then B once A completes, finishing the run.
    state
        .store
        .insert_run(&Run {
            id: run_id,
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            mode: RunMode::Standard,
            goal: Some("Ordered DAG".into()),
            plan_id: None,
            plan_review: PlanReviewMode::Off,
            scope: None,
            base_commit: Some(head),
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

    let task_a = Task {
        id: id_a,
        run_id,
        plan_task: None,
        title: "First".into(),
        description: "First step".into(),
        acceptance: Vec::new(),
        complexity: ComplexityBand::Simple,
        risk: RiskLevel::Low,
        family: None,
        required_capabilities: BTreeSet::new(),
        depends_on: Vec::new(),
        state: TaskState::Queued,
        assigned_worker: None,
        route: None,
        attempts: 0,
        escalations: 0,
        created_at: now,
        updated_at: now,
        generation: 0,
        criteria: Vec::new(),
    };
    let mut task_b = task_a.clone();
    task_b.id = id_b;
    task_b.title = "Second".into();
    task_b.depends_on = vec![id_a];

    rookery_server::Scheduler::validate_task_dag(&[task_a.clone(), task_b.clone()]).unwrap();
    state.store.insert_tasks(&[task_a, task_b]).await.unwrap();
    state.scheduler.dispatch_run(run_id).await.unwrap();

    wait_for(Duration::from_secs(10), || async {
        state
            .store
            .get_run(run_id)
            .await
            .is_ok_and(|r| r.state == RunState::Completed)
    })
    .await;

    let final_a = state.store.get_task(id_a).await.unwrap();
    let final_b = state.store.get_task(id_b).await.unwrap();
    assert_eq!(final_a.state, TaskState::Complete);
    assert_eq!(final_b.state, TaskState::Complete);
    assert!(final_b.updated_at >= final_a.updated_at);
}

#[tokio::test]
async fn e2e_plan_gate_blocks_writers_until_approved_and_daemon_stop_checkpoints() {
    use rookery_core::{
        api::operator::{ApprovePlanRequest, DaemonStopRequest, StopReport},
        domain::plan::{Plan, PlanBasis, PlanContent, PlanRevision, PlanState, PlanTask},
        ids::{PlanId, RevisionNumber, TaskKey},
        traits::store::PlanStore,
    };

    let dir = TempDir::new().unwrap();
    let (repo, head) = init_temp_repo(dir.path());
    let bin = install_fake_driver(&dir.path().join("bin"), "claude-code");
    let (machine, manifest) = build_single_harness_config(
        repo,
        HarnessKind::ClaudeCode,
        ProviderKind::Claude,
        bin,
        2,
        1,
        None,
    );

    let mut opts = DaemonOptions::new(dir.path().join("state"));
    opts.machine = machine;
    opts.manifest = manifest;
    let state = DaemonState::open(opts).await.unwrap();
    mark_routes_verified(&state).await;

    let running = state
        .clone()
        .start_servers(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
    let now = state.clock.now();
    let policy = state
        .config
        .read()
        .await
        .authorize_team(
            &ProjectId::new("demo").unwrap(),
            &TeamName::new("feature").unwrap(),
        )
        .unwrap();

    // Create an unapproved plan with revision 1.
    let plan_id = PlanId::new();
    state
        .store
        .insert_plan(&Plan {
            id: plan_id,
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            state: PlanState::Ready,
            current_revision: RevisionNumber(0),
            review_rounds: 0,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    let rev1 = PlanRevision::new(
        plan_id,
        RevisionNumber(1),
        PlanBasis {
            goal: "Implement feature".into(),
            constraints: Vec::new(),
            base_commit: Some(head.clone()),
            policy_version: policy.version.clone(),
            review_mode: PlanReviewMode::Off,
            scope: None,
        },
        PlanContent {
            summary: "Single writer task".into(),
            tasks: vec![PlanTask {
                key: TaskKey::new("t1").unwrap(),
                title: "Write code".into(),
                description: "Implement money.py".into(),
                deliverables: vec!["money.py".into()],
                acceptance_checks: vec!["tests pass".into()],
                depends_on: Vec::new(),
                complexity: ComplexityBand::Simple,
                risk: RiskLevel::Low,
                family: None,
                required_capabilities: BTreeSet::new(),
                file_boundaries: vec!["money.py".into()],
            }],
            assumptions: Vec::new(),
            risks: Vec::new(),
            alternatives: Vec::new(),
            required_reviews: Vec::new(),
            verification: vec!["unittest".into()],
            rollback: vec!["revert".into()],
            estimated_workload: Some("small".into()),
        },
        Actor::Operator,
        now,
    );
    state.store.append_revision(&rev1).await.unwrap();
    let mut ready = state.store.get_plan(plan_id).await.unwrap();
    ready.state = PlanState::Ready;
    state
        .store
        .update_plan(&ready, PlanState::Revised)
        .await
        .unwrap();

    // Start a run tied to the UNAPPROVED plan -> writer task must block in Waiting(Approval)!
    let run_id = RunId::new();
    state
        .store
        .insert_run(&Run {
            id: run_id,
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            mode: RunMode::Standard,
            goal: None,
            plan_id: Some(plan_id),
            plan_review: PlanReviewMode::Off,
            scope: None,
            base_commit: Some(head),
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
    let task_id = TaskId::new();
    state
        .store
        .insert_tasks(&[Task {
            id: task_id,
            run_id,
            plan_task: Some(TaskKey::new("t1").unwrap()),
            title: "Write code".into(),
            description: "Implement money.py".into(),
            acceptance: vec!["tests pass".into()],
            complexity: ComplexityBand::Simple,
            risk: RiskLevel::Low,
            family: None,
            required_capabilities: BTreeSet::new(),
            depends_on: Vec::new(),
            state: TaskState::Queued,
            assigned_worker: None,
            route: None,
            attempts: 0,
            escalations: 0,
            created_at: now,
            updated_at: now,
            generation: 0,
            criteria: Vec::new(),
        }])
        .await
        .unwrap();

    state.scheduler.dispatch_run(run_id).await.unwrap();
    assert_eq!(
        state.store.get_task(task_id).await.unwrap().state,
        TaskState::Waiting(WaitReason::Approval)
    );
    assert!(state.store.list_workers(run_id).await.unwrap().is_empty());

    // Now approve plan revision 1 via Operator API, requeue task, and run daemon stop (Checkpoint)!
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let auth = format!("Bearer {}", running.state.auth.operator_token());

    let app_resp = client
        .post(format!(
            "{}/v1/plans/{plan_id}/approve",
            running.operator_url()
        ))
        .header("authorization", &auth)
        .json(&ApprovePlanRequest {
            revision: RevisionNumber(1),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(app_resp.status(), 200);

    // Move task back to Queued and hold the worker so we can test `POST /v1/daemon/stop` checkpointing.
    running
        .state
        .scheduler
        .set_worker_env("ROOKERY_FIXTURE", "hold")
        .await;
    running
        .state
        .store
        .transition_task(
            task_id,
            TaskState::Waiting(WaitReason::Approval),
            TaskState::Queued,
            running.state.clock.now(),
        )
        .await
        .unwrap();
    running.state.scheduler.dispatch_run(run_id).await.unwrap();
    assert_eq!(
        running.state.store.get_task(task_id).await.unwrap().state,
        TaskState::Running
    );

    let stop_resp = client
        .post(format!("{}/v1/daemon/stop", running.operator_url()))
        .header("authorization", &auth)
        .json(&DaemonStopRequest {
            mode: StopMode::Checkpoint,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(stop_resp.status(), 200);
    let report: StopReport = stop_resp.json().await.unwrap();
    assert_eq!(report.checkpointed, 1);
    assert_eq!(report.terminated, 1);
    assert_eq!(
        running.state.store.get_run(run_id).await.unwrap().state,
        RunState::Interrupted
    );

    running.shutdown().await;
}
