//! Smoke tests and complete spec 6.4 CLI parsing coverage for `rookery`.

use assert_cmd::Command;
use clap::{CommandFactory, Parser};
use rookery_cli::cli::{Cli, Command as Sub};
use rookery_core::ids::{PlanId, QuestionId, RunId, ScopeId, TaskId, WorkerId};

#[test]
fn clap_definition_is_consistent() {
    Cli::command().debug_assert();
}

#[test]
fn prints_version() {
    let out = Command::cargo_bin("rookery")
        .unwrap()
        .arg("--version")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.starts_with("rookery "), "{stdout}");
    assert!(stdout.contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn prints_help() {
    let out = Command::cargo_bin("rookery")
        .unwrap()
        .arg("--help")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("Usage: rookery"), "{stdout}");
}

#[test]
fn json_version_reports_api_version() {
    let out = Command::cargo_bin("rookery")
        .unwrap()
        .arg("--json")
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("\"api_version\":\"v1\""), "{stdout}");
    let v: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(v["name"], "rookery");
    assert_eq!(v["api_version"], "v1");
}

#[test]
fn parses_every_command_in_spec_6_4() {
    let run_id = RunId::new().to_string();
    let task_id = TaskId::new().to_string();
    let agent_id = WorkerId::new().to_string();
    let plan_id = PlanId::new().to_string();
    let question_id = QuestionId::new().to_string();
    let scope_id = ScopeId::new().to_string();

    let invocations: Vec<Vec<&str>> = vec![
        vec!["rookery", "init"],
        vec!["rookery", "routes", "health", "--json"],
        vec!["rookery", "pools", "show"],
        vec!["rookery", "recovery", "status", &run_id],
        vec![
            "rookery",
            "recovery",
            "resume",
            &run_id,
            &task_id,
            "--extend-minutes",
            "30",
        ],
        vec![
            "rookery",
            "recovery",
            "resume",
            &run_id,
            &task_id,
            "--continue-in-place",
        ],
        vec![
            "rookery",
            "recovery",
            "resume",
            &run_id,
            &task_id,
            "--discard-work",
        ],
        vec![
            "rookery",
            "recovery",
            "simulate",
            "--fixture",
            "quality-baseline",
        ],
        vec![
            "rookery",
            "recovery",
            "replace-lead",
            &run_id,
            "--generation",
            "2",
        ],
        vec!["rookery", "recovery", "replace-reviewer", &run_id, &task_id],
        vec![
            "rookery",
            "recovery",
            "replace-plan-reviewer",
            &plan_id,
            "--revision",
            "2",
        ],
        vec!["rookery", "usage", &run_id, "--by", "phase"],
        vec![
            "rookery", "criteria", "waive", &task_id, "ac-1", "--reason", "checked",
        ],
        vec!["rookery", "criteria", "recheck", &task_id],
        vec!["rookery", "task", "resume", &task_id],
        vec!["rookery", "doctor", "--json"],
        vec!["rookery", "deps", "plan"],
        vec!["rookery", "deps", "install"],
        vec![
            "rookery",
            "profiles",
            "add",
            "--provider",
            "claude",
            "--name",
            "claude-lab",
        ],
        vec![
            "rookery",
            "profiles",
            "add",
            "--provider",
            "codex",
            "--name",
            "codex-lab",
        ],
        vec![
            "rookery",
            "profiles",
            "add",
            "--provider",
            "google",
            "--name",
            "google-lab",
        ],
        vec!["rookery", "profiles", "list"],
        vec!["rookery", "profiles", "verify", "codex-lab"],
        vec!["rookery", "profiles", "reauthenticate", "codex-lab"],
        vec!["rookery", "profiles", "rename", "old-lab", "new-lab"],
        vec!["rookery", "profiles", "remove", "codex-lab"],
        vec!["rookery", "models", "list"],
        vec![
            "rookery",
            "models",
            "add",
            "--profile",
            "qwen-lab",
            "--backend",
            "ollama",
            "--model",
            "qwen3.5:9b",
        ],
        vec!["rookery", "models", "doctor", "--profile", "qwen-lab"],
        vec!["rookery", "catalog", "list"],
        vec!["rookery", "catalog", "verify", "codex-premium"],
        vec!["rookery", "catalog", "show", "codex-premium"],
        vec!["rookery", "catalog", "discover", "--profile", "claude-lab"],
        vec!["rookery", "catalog", "list", "--purpose", "cybersecurity"],
        vec![
            "rookery",
            "security",
            "scope",
            "create",
            "--project",
            "demo",
            "--file",
            "security-scope.toml",
        ],
        vec!["rookery", "security", "scope", "show", &scope_id],
        vec![
            "rookery",
            "security",
            "scope",
            "approve",
            &scope_id,
            "--revision",
            "1",
        ],
        vec!["rookery", "security", "scope", "revoke", &scope_id],
        vec![
            "rookery",
            "run",
            "--project",
            "demo",
            "--team",
            "adaptive",
            "--mode",
            "cybersecurity",
            "--scope",
            &scope_id,
            "--goal",
            "Review authentication and propose fixes",
        ],
        vec![
            "rookery",
            "routing",
            "simulate",
            "--project",
            "demo",
            "--team",
            "adaptive",
            "--goal",
            "Update documentation",
        ],
        vec!["rookery", "routing", "explain", &run_id, &task_id],
        vec!["rookery", "usage", &run_id],
        vec!["rookery", "daemon", "start"],
        vec!["rookery", "daemon", "status"],
        vec!["rookery", "daemon", "stop"],
        vec!["rookery", "daemon", "stop", "--mode", "stop-workers"],
        vec![
            "rookery",
            "run",
            "--project",
            "demo",
            "--team",
            "feature",
            "--dry-run",
        ],
        vec![
            "rookery",
            "run",
            "--project",
            "demo",
            "--team",
            "feature",
            "--goal",
            "Implement format_cents and tests",
        ],
        vec![
            "rookery",
            "plan",
            "create",
            "--project",
            "demo",
            "--team",
            "adaptive",
            "--goal",
            "Add a feature",
        ],
        vec!["rookery", "plan", "show", &plan_id],
        vec!["rookery", "plan", "review", &plan_id],
        vec![
            "rookery",
            "plan",
            "answer",
            &plan_id,
            &question_id,
            "Use SQLite WAL",
        ],
        vec!["rookery", "plan", "approve", &plan_id, "--revision", "2"],
        vec![
            "rookery",
            "run",
            "--project",
            "demo",
            "--team",
            "adaptive",
            "--plan",
            &plan_id,
        ],
        vec![
            "rookery",
            "run",
            "--project",
            "demo",
            "--team",
            "adaptive",
            "--goal-file",
            "goal.md",
            "--plan-review",
            "auto",
        ],
        vec!["rookery", "status", &run_id],
        vec!["rookery", "logs", &run_id],
        vec!["rookery", "logs", &run_id, "--agent", &agent_id],
        vec!["rookery", "attach", &run_id, &agent_id],
        vec![
            "rookery",
            "message",
            &run_id,
            &agent_id,
            "Please review the test cases.",
        ],
        vec!["rookery", "pause", &run_id],
        vec!["rookery", "resume", &run_id],
        vec!["rookery", "stop", &run_id],
        vec!["rookery", "cleanup", &run_id],
        vec!["rookery", "decisions", "list", &run_id],
        vec!["rookery", "mcp", "serve", "--transport", "stdio"],
        vec!["rookery", "dashboard", "--terminal"],
        vec!["rookery", "dashboard", "--web"],
        vec!["rookery", "export", "--output", "workspace.tar.gz"],
        vec!["rookery", "import", "workspace.tar.gz", "--dry-run"],
        vec![
            "rookery",
            "import",
            "workspace.tar.gz",
            "--rebind",
            "claude-lab=my-claude",
        ],
    ];

    for argv in invocations {
        let parsed = Cli::try_parse_from(&argv)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", argv.join(" ")));
        assert!(parsed.command.is_some(), "expected subcommand for {argv:?}");
    }
}

#[test]
fn rejects_invalid_ids_and_conflicting_flags() {
    let task_id = TaskId::new().to_string();
    // Passing a TaskId where RunId is expected must fail at parse time.
    assert!(Cli::try_parse_from(["rookery", "status", &task_id]).is_err());

    // Revision 0 is invalid.
    let plan_id = PlanId::new().to_string();
    assert!(
        Cli::try_parse_from(["rookery", "plan", "approve", &plan_id, "--revision", "0"]).is_err()
    );

    // The two operator exits of a quarantined recovery exclude each other.
    let run_id = RunId::new().to_string();
    assert!(Cli::try_parse_from([
        "rookery",
        "recovery",
        "resume",
        &run_id,
        &task_id,
        "--continue-in-place",
        "--discard-work",
    ])
    .is_err());

    // Dashboard requires exactly one of --terminal or --web.
    assert!(Cli::try_parse_from(["rookery", "dashboard"]).is_err());
    assert!(Cli::try_parse_from(["rookery", "dashboard", "--terminal", "--web"]).is_err());

    // --goal and --goal-file conflict.
    assert!(Cli::try_parse_from([
        "rookery",
        "run",
        "--project",
        "demo",
        "--team",
        "feature",
        "--goal",
        "x",
        "--goal-file",
        "goal.md"
    ])
    .is_err());

    // Invalid --rebind syntax.
    assert!(
        Cli::try_parse_from(["rookery", "import", "ws.tar.gz", "--rebind", "no-equals"]).is_err()
    );

    // Invalid profile name.
    assert!(Cli::try_parse_from([
        "rookery",
        "profiles",
        "add",
        "--provider",
        "claude",
        "--name",
        "../bad"
    ])
    .is_err());
}

#[test]
fn global_json_flag_works_before_or_after_subcommand() {
    let a = Cli::try_parse_from(["rookery", "--json", "profiles", "list"]).unwrap();
    let b = Cli::try_parse_from(["rookery", "profiles", "list", "--json"]).unwrap();
    assert!(a.json);
    assert!(b.json);
    assert!(matches!(a.command, Some(Sub::Profiles(_))));
    assert!(matches!(b.command, Some(Sub::Profiles(_))));
}

#[test]
fn binary_init_export_import_and_deps_plan_json_snapshots() {
    let tmp = tempfile::TempDir::new().unwrap();
    let ws = tmp.path().join("ws");
    let cfg = tmp.path().join("cfg");
    let state = tmp.path().join("state");
    let archive = tmp.path().join("bundle.tar.gz");
    let imported = tmp.path().join("ws-imported");

    // 1. `rookery init --json`
    let init_out = Command::cargo_bin("rookery")
        .unwrap()
        .args([
            "--json",
            "--workspace-dir",
            ws.to_str().unwrap(),
            "--config-dir",
            cfg.to_str().unwrap(),
            "--state-dir",
            state.to_str().unwrap(),
            "init",
        ])
        .assert()
        .success();
    let init_json: serde_json::Value =
        serde_json::from_slice(&init_out.get_output().stdout).unwrap();
    assert!(init_json["created"].as_array().unwrap().len() >= 7);
    assert!(init_json["skipped"].as_array().unwrap().is_empty());

    // 2. `rookery deps plan --json`
    let deps_out = Command::cargo_bin("rookery")
        .unwrap()
        .args([
            "--json",
            "--workspace-dir",
            ws.to_str().unwrap(),
            "--config-dir",
            cfg.to_str().unwrap(),
            "--state-dir",
            state.to_str().unwrap(),
            "deps",
            "plan",
        ])
        .assert()
        .success();
    let deps_json: serde_json::Value =
        serde_json::from_slice(&deps_out.get_output().stdout).unwrap();
    assert_eq!(deps_json["schema_version"], 1);
    assert!(deps_json["tools"].as_array().unwrap().len() >= 5);

    // 3. `rookery export --output ... --json`
    let exp_out = Command::cargo_bin("rookery")
        .unwrap()
        .args([
            "--json",
            "--workspace-dir",
            ws.to_str().unwrap(),
            "--config-dir",
            cfg.to_str().unwrap(),
            "--state-dir",
            state.to_str().unwrap(),
            "export",
            "--output",
            archive.to_str().unwrap(),
        ])
        .assert()
        .success();
    let exp_json: serde_json::Value = serde_json::from_slice(&exp_out.get_output().stdout).unwrap();
    assert_eq!(exp_json["schema_version"], 1);
    assert!(archive.is_file());

    // 4. `rookery import ... --dry-run --json`
    let dry_out = Command::cargo_bin("rookery")
        .unwrap()
        .args([
            "--json",
            "--workspace-dir",
            ws.to_str().unwrap(),
            "--config-dir",
            cfg.to_str().unwrap(),
            "--state-dir",
            state.to_str().unwrap(),
            "import",
            archive.to_str().unwrap(),
            "--dry-run",
            "--target-dir",
            imported.to_str().unwrap(),
        ])
        .assert()
        .success();
    let dry_json: serde_json::Value = serde_json::from_slice(&dry_out.get_output().stdout).unwrap();
    assert_eq!(dry_json["dry_run"], true);
    assert!(!imported.exists());

    // 5. `rookery import ... --json`
    let imp_out = Command::cargo_bin("rookery")
        .unwrap()
        .args([
            "--json",
            "--workspace-dir",
            ws.to_str().unwrap(),
            "--config-dir",
            cfg.to_str().unwrap(),
            "--state-dir",
            state.to_str().unwrap(),
            "import",
            archive.to_str().unwrap(),
            "--target-dir",
            imported.to_str().unwrap(),
        ])
        .assert()
        .success();
    let imp_json: serde_json::Value = serde_json::from_slice(&imp_out.get_output().stdout).unwrap();
    assert_eq!(imp_json["dry_run"], false);
    assert!(imported.join("config/workspace.toml").is_file());

    // 6. Second import into same directory exits with Conflict (6).
    Command::cargo_bin("rookery")
        .unwrap()
        .args([
            "--json",
            "--workspace-dir",
            ws.to_str().unwrap(),
            "--config-dir",
            cfg.to_str().unwrap(),
            "--state-dir",
            state.to_str().unwrap(),
            "import",
            archive.to_str().unwrap(),
            "--target-dir",
            imported.to_str().unwrap(),
        ])
        .assert()
        .code(6);
}

// ---- Task 12: operator surfaces against a real loopback daemon --------------

mod operator_surfaces {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use rookery_cli::cli::Cli;
    use rookery_cli::commands::execute;
    use rookery_core::config::{MachineConfig, WorkspaceManifest};
    use rookery_core::domain::budget::UsageRecord;
    use rookery_core::domain::catalog::MeasuredQuality;
    use rookery_core::domain::plan::PlanReviewMode;
    use rookery_core::domain::profile::VerificationStatus;
    use rookery_core::domain::provider::BillingMode;
    use rookery_core::domain::run::{Run, RunMode, RunState};
    use rookery_core::error::ExitCode;
    use rookery_core::ids::{ProjectId, RouteId, RunId, TeamName};
    use rookery_core::routing::{binding_digest, Status as RouteStatus};
    use rookery_core::traits::store::{BudgetStore, RunStore};
    use rookery_server::{DaemonOptions, DaemonState};
    use tempfile::TempDir;

    pub(super) struct Daemon {
        dir: TempDir,
        pub(super) state: DaemonState,
        marker: PathBuf,
    }

    impl Daemon {
        pub(super) fn state_dir(&self) -> PathBuf {
            self.dir.path().join("state")
        }
    }

    /// A harness stand-in that records any invocation: a provider call
    /// would create `marker`.
    fn fake_harness(dir: &Path, marker: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let exe = dir.join("fake-harness");
        std::fs::write(
            &exe,
            format!(
                "#!/bin/sh\necho invoked >> '{}'\nexit 1\n",
                marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        exe
    }

    pub(super) async fn start_daemon() -> Daemon {
        let dir = TempDir::new().unwrap();
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let marker = dir.path().join("provider-called");
        let exe = fake_harness(dir.path(), &marker);
        let machine = format!(
            r#"
schema_version = 1
[daemon]
bind = "127.0.0.1:0"
[runtimes.native]
kind = "native"
attended = true
[bindings.claude-a]
provider = "claude"
harness = "claude-code"
runtime = "native"
account_ref = "acct-a"
executable = "{exe}"
[bindings.claude-b]
provider = "claude"
harness = "claude-code"
runtime = "native"
account_ref = "acct-b"
executable = "{exe}"
usage_cap = {{ max_fraction = 0.5, allow_unknown_usage = true }}
[bindings.codex-c]
provider = "codex"
harness = "codex"
runtime = "native"
account_ref = "acct-c"
executable = "{exe}"
[account_pools.claude-main]
provider = "claude"
members = ["claude-a", "claude-b"]
switch_threshold = 0.98
in_session = true
terms_acknowledged = true
[model_routes.claude-a]
profile = "claude-a"
model_id = "claude-model"
tier = "standard"
billing_mode = "subscription"
relative_cost = 1
context_limit = 200000
verified = true
capabilities = ["read", "edit", "review", "message"]
[model_routes.claude-b]
profile = "claude-b"
model_id = "claude-model"
tier = "standard"
billing_mode = "subscription"
relative_cost = 2
context_limit = 200000
verified = true
capabilities = ["read", "edit", "review", "message"]
[model_routes.codex-c]
profile = "codex-c"
model_id = "gpt-model"
tier = "standard"
billing_mode = "subscription"
relative_cost = 3
context_limit = 200000
verified = true
capabilities = ["read", "edit", "review", "message"]
[projects.demo]
repository = "{repo}"
allowed_profiles = ["claude-a", "claude-b", "codex-c"]
allowed_routes = ["claude-a", "claude-b", "codex-c"]
max_agents = 2
max_minutes = 30
allowed_billing_modes = ["subscription"]
data_policy = "hybrid"
[projects.demo.resilience]
enabled = true
"#,
            exe = exe.display(),
            repo = repo.display()
        );
        let workspace = r#"
schema_version = 1
[projects.demo]
allowed_profiles = ["claude-a", "claude-b", "codex-c"]
allowed_routes = ["claude-a", "claude-b", "codex-c"]
max_agents = 2
max_minutes = 30
allowed_billing_modes = ["subscription"]
data_policy = "hybrid"
[teams.solo]
description = "one worker"
[teams.solo.routing]
strategy = "cost-first"
allowed_routes = ["claude-a", "claude-b", "codex-c"]
[teams.solo.roles.worker]
role = "developer"
routing = "auto"
candidate_routes = ["claude-a", "claude-b", "codex-c"]
"#;
        let machine = MachineConfig::from_toml_str(&machine, "machine.toml").unwrap();
        let manifest = WorkspaceManifest::from_toml_str(workspace, "workspace.toml").unwrap();
        let mut opts = DaemonOptions::new(dir.path().join("state"));
        opts.machine = machine.clone();
        opts.manifest = manifest;
        let state = DaemonState::open(opts).await.unwrap();
        let now = state.clock.now();
        for rid in machine.model_routes.keys() {
            state
                .set_route_status(
                    rid.clone(),
                    RouteStatus {
                        binding: binding_digest(&machine, rid).unwrap(),
                        verification: VerificationStatus::Verified {
                            at: now,
                            evidence: "fixture".into(),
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
        let running = state
            .clone()
            .start_servers(
                "127.0.0.1:0".parse().unwrap(),
                "127.0.0.1:0".parse().unwrap(),
            )
            .await
            .unwrap();
        // The servers run until the state is dropped with the test.
        std::mem::forget(running);
        Daemon { dir, state, marker }
    }

    pub(super) async fn run_cli(state_dir: &Path, args: &[&str]) -> (ExitCode, String, String) {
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

    async fn insert_run(state: &DaemonState) -> RunId {
        let now = state.clock.now();
        let id = RunId::new();
        state
            .store
            .insert_run(&Run {
                id,
                project: ProjectId::new("demo").unwrap(),
                team: TeamName::new("solo").unwrap(),
                mode: RunMode::Standard,
                goal: Some("g".into()),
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
        id
    }

    #[tokio::test]
    async fn cli_recovery_simulate_makes_no_provider_calls() {
        let d = start_daemon().await;
        let (code, out, err) = run_cli(
            &d.state_dir(),
            &[
                "--json",
                "recovery",
                "simulate",
                "--fixture",
                "quota-exhaustion",
                "--project",
                "demo",
                "--team",
                "solo",
            ],
        )
        .await;
        assert_eq!(code, ExitCode::Success, "{err}");
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(v["adapter_launches"], 0);
        let steps = v["steps"].as_array().unwrap();
        let a = steps.iter().find(|s| s["exhausted"] == "claude-a").unwrap();
        assert_eq!(a["selected"], "claude-b", "pool member first: {v}");
        assert_eq!(a["tier"], "pool_route");
        // Human output too.
        let (code, out, _) = run_cli(
            &d.state_dir(),
            &[
                "recovery",
                "simulate",
                "--fixture",
                "quota-and-budget",
                "--project",
                "demo",
                "--team",
                "solo",
            ],
        )
        .await;
        assert_eq!(code, ExitCode::Success);
        assert!(out.contains("adapter launches: 0"), "{out}");
        assert!(!d.marker.exists(), "a provider harness was invoked");
        assert!(d
            .state
            .store
            .list_runs(&Default::default())
            .await
            .unwrap()
            .is_empty());

        // The quality baseline (ruling R7) runs locally: no daemon, no
        // provider call, the report section is written.
        let report = d.dir.path().join("verification-report.md");
        std::fs::write(&report, "# Verification report\n").unwrap();
        let fixtures =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/quality");
        let empty = TempDir::new().unwrap();
        let (code, out, err) = run_cli(
            empty.path(),
            &[
                "--json",
                "recovery",
                "simulate",
                "--fixture",
                "quality-baseline",
                "--fixtures-dir",
                fixtures.to_str().unwrap(),
                "--report",
                report.to_str().unwrap(),
            ],
        )
        .await;
        assert_eq!(code, ExitCode::Success, "{err}");
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(v["provider_calls"], 0);
        assert!(v["fixtures"].as_u64().unwrap() >= 5, "{v}");
        let doc = std::fs::read_to_string(&report).unwrap();
        assert!(doc.contains("<!-- quality-baseline:start -->"), "{doc}");
        assert!(doc.contains("<!-- quality-baseline:end -->"));
        assert!(!d.marker.exists());
    }

    #[tokio::test]
    async fn cli_usage_by_account_attributes_pool_members() {
        let d = start_daemon().await;
        let run = insert_run(&d.state).await;
        let now = d.state.clock.now();
        let rec = |route: &str, input: u64| UsageRecord {
            run_id: run,
            task_id: None,
            worker_id: None,
            route: Some(RouteId::new(route).unwrap()),
            billing_mode: BillingMode::Subscription,
            input_tokens: Some(input),
            output_tokens: Some(1),
            spend: None,
            wall_ms: None,
            local_compute_ms: None,
            plan_review: false,
            recorded_at: now,
            cached_input_tokens: None,
            image_units: None,
            tool_calls: None,
            quota_units: None,
            cumulative: false,
            attempt: None,
            session_id: None,
            session_totals: None,
            account_quota_bp: None,
        };
        for r in [rec("claude-a", 100), rec("claude-b", 7), rec("codex-c", 3)] {
            d.state.store.record_usage(&r).await.unwrap();
        }
        let run_s = run.to_string();
        let (code, out, err) = run_cli(&d.state_dir(), &["usage", &run_s, "--by", "account"]).await;
        assert_eq!(code, ExitCode::Success, "{err}");
        assert!(out.contains("Totals by Account"), "{out}");
        assert!(
            out.contains("acct-a (claude-a) pool=claude-main records=1 in=100"),
            "{out}"
        );
        assert!(
            out.contains("acct-b (claude-b) pool=claude-main records=1 in=7"),
            "{out}"
        );
        assert!(out.contains("acct-c (codex-c) records=1 in=3"), "{out}");
        let (code, out, _) = run_cli(
            &d.state_dir(),
            &["--json", "usage", &run_s, "--by", "route"],
        )
        .await;
        assert_eq!(code, ExitCode::Success);
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(v["by"], "route");
        assert_eq!(v["breakdown"].as_array().unwrap().len(), 3);
    }

    /// Carry 6 and the cap flag, in the CLI.
    #[tokio::test]
    async fn cli_routes_health_and_pools_show_caps_and_proxy_compat() {
        let d = start_daemon().await;
        let (code, out, err) = run_cli(&d.state_dir(), &["routes", "health"]).await;
        assert_eq!(code, ExitCode::Success, "{err}");
        assert!(
            out.contains("cap=50.0% (unenforced: usage unknown)"),
            "{out}"
        );
        assert!(out.contains("reset=unknown"), "{out}");
        assert!(
            out.contains("proxy: Unverified (live gate unverified"),
            "{out}"
        );
        let (code, out, err) = run_cli(&d.state_dir(), &["pools", "show"]).await;
        assert_eq!(code, ExitCode::Success, "{err}");
        assert!(out.contains("Pool claude-main provider=claude"), "{out}");
        assert!(out.contains("tier 1 (in-session): off"), "{out}");
        assert!(out.contains("not verified for the account proxy"), "{out}");
        assert!(out.contains("1. claude-a account=acct-a"), "{out}");
        assert!(out.contains("2. claude-b account=acct-b"), "{out}");
        let (code, out, _) = run_cli(&d.state_dir(), &["--json", "pools", "show"]).await;
        assert_eq!(code, ExitCode::Success);
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(v["pools"][0]["members"][1]["cap_bp"], 5000);
        assert_eq!(v["pools"][0]["members"][1]["switch_point_bp"], 5000);
    }

    #[tokio::test]
    async fn cli_recovery_status_shows_the_run_summary() {
        let d = start_daemon().await;
        let run = insert_run(&d.state).await;
        let run_s = run.to_string();
        let (code, out, err) = run_cli(&d.state_dir(), &["recovery", "status", &run_s]).await;
        assert_eq!(code, ExitCode::Success, "{err}");
        assert!(out.contains(&format!("Run {run_s}: healthy")), "{out}");
        let (code, _, err) = run_cli(
            &d.state_dir(),
            &[
                "recovery",
                "resume",
                &run_s,
                &rookery_core::ids::TaskId::new().to_string(),
            ],
        )
        .await;
        assert_ne!(code, ExitCode::Success);
        assert!(
            err.contains("not_found") || err.contains("not found"),
            "{err}"
        );
    }
}

mod dry_run_preflight {
    use super::operator_surfaces::{run_cli, start_daemon};
    use rookery_core::error::ExitCode;

    /// Task 10's preflight and the cap headroom show in the dry-run output.
    #[tokio::test]
    async fn cli_dry_run_shows_preflight_and_headroom_against_the_operator_cap() {
        let d = start_daemon().await;
        let (code, out, err) = run_cli(
            &d.state_dir(),
            &["run", "--project", "demo", "--team", "solo", "--dry-run"],
        )
        .await;
        assert_eq!(code, ExitCode::Success, "{err}{out}");
        assert!(
            out.contains("preflight (estimate; no inference was run):"),
            "{out}"
        );
        assert!(out.contains("    low:  "), "{out}");
        assert!(out.contains("    high: "), "{out}");
        assert!(out.contains("    recovery allowance: "), "{out}");
        assert!(out.contains("    unknown: "), "{out}");
        assert!(out.contains("    omitted optional work: "), "{out}");
        assert!(
            out.contains("account headroom (against the operator cap):"),
            "{out}"
        );
        assert!(
            out.contains("profile=claude-b cap=50.0% used=unknown headroom=unknown"),
            "{out}"
        );
    }
}

mod operator_actions {
    use super::operator_surfaces::{run_cli, start_daemon};
    use rookery_core::domain::criteria::Criterion;
    use rookery_core::domain::plan::PlanReviewMode;
    use rookery_core::domain::provider::{ComplexityBand, RiskLevel};
    use rookery_core::domain::run::{Run, RunMode, RunState};
    use rookery_core::domain::task::{Task, TaskState};
    use rookery_core::error::ExitCode;
    use rookery_core::ids::{CriterionId, ProjectId, RunId, TaskId, TeamName};
    use rookery_core::traits::store::{RunStore, TaskStore};
    use std::collections::BTreeSet;

    /// Carries 2 and 3 through the CLI: waivers show as "waived by
    /// operator", stale fences are refused with the daemon's reason.
    #[tokio::test]
    async fn cli_operator_actions_waive_and_fence() {
        let d = start_daemon().await;
        let now = d.state.clock.now();
        let run = RunId::new();
        d.state
            .store
            .insert_run(&Run {
                id: run,
                project: ProjectId::new("demo").unwrap(),
                team: TeamName::new("solo").unwrap(),
                mode: RunMode::Standard,
                goal: Some("g".into()),
                plan_id: None,
                plan_review: PlanReviewMode::Off,
                scope: None,
                base_commit: None,
                state: RunState::Paused,
                created_at: now,
                updated_at: now,
                coordinator_generation: 3,
                lead_ack: None,
                execute_on_approval: false,
                deadline_extension_minutes: 0,
            })
            .await
            .unwrap();
        let task = Task {
            id: TaskId::new(),
            run_id: run,
            plan_task: None,
            title: "t".into(),
            description: "t".into(),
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
            criteria: vec![
                Criterion::pending(CriterionId::new("ac-1").unwrap(), "tests pass"),
                Criterion::check(CriterionId::new("check-1").unwrap(), "make test"),
            ],
        };
        d.state
            .store
            .insert_tasks(std::slice::from_ref(&task))
            .await
            .unwrap();
        let (run_s, task_s) = (run.to_string(), task.id.to_string());
        let sd = d.state_dir();

        let (code, out, err) = run_cli(
            &sd,
            &[
                "criteria",
                "waive",
                &task_s,
                "check-1",
                "--reason",
                "verified by hand",
            ],
        )
        .await;
        assert_eq!(code, ExitCode::Success, "{err}");
        assert!(
            out.contains("[check-1] (waived by operator) make test"),
            "{out}"
        );
        assert!(out.contains("[ac-1] (pending) tests pass"), "{out}");
        assert!(!out.contains("(passed)"), "{out}");
        let (code, out, _) = run_cli(&sd, &["criteria", "recheck", &task_s]).await;
        assert_eq!(code, ExitCode::Success);
        assert!(out.contains("not met: ac-1 (pending)"), "{out}");

        // A stale coordinator generation is refused.
        let (code, _, err) = run_cli(
            &sd,
            &["recovery", "replace-lead", &run_s, "--generation", "2"],
        )
        .await;
        assert_ne!(code, ExitCode::Success);
        assert!(err.contains("stale coordinator generation 2"), "{err}");
        // A reviewer replacement needs a task awaiting review.
        let (code, _, err) = run_cli(&sd, &["recovery", "replace-reviewer", &run_s, &task_s]).await;
        assert_ne!(code, ExitCode::Success);
        assert!(err.contains("not awaiting review"), "{err}");
        // A queued task is not resumed by the operator.
        let (code, _, err) = run_cli(&sd, &["task", "resume", &task_s]).await;
        assert_ne!(code, ExitCode::Success);
        assert!(
            err.contains("only a task waiting for clarification"),
            "{err}"
        );
        let t = d.state.store.get_task(task.id).await.unwrap();
        assert_eq!(t.state, TaskState::Queued);
    }
}
