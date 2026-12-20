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
