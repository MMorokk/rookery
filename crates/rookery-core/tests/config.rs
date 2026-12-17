//! Configuration parsing, validation and authorization (good and bad cases).

mod common;

use common::*;
use rookery_core::config::{
    authorize, ConfigError, DependencyLock, MachineConfig, RouteSelection, WorkspaceManifest,
};
use rookery_core::domain::DataPolicy;

fn assert_issue(err: &ConfigError, path: &str, needle: &str) {
    let found = err
        .issues()
        .iter()
        .any(|i| i.path == path && i.message.contains(needle));
    assert!(
        found,
        "expected issue at `{path}` containing `{needle}`, got:\n{err}"
    );
}

fn machine_with(edit: impl FnOnce(&mut String)) -> Result<MachineConfig, ConfigError> {
    let mut text = read("config/machine.example.toml");
    edit(&mut text);
    MachineConfig::from_toml_str(&text, "machine")
}

// ---- good ------------------------------------------------------------------

#[test]
fn examples_and_dependency_lock_validate() {
    let m = machine();
    assert_eq!(m.bindings.len(), 4);
    let ws = workspace();
    assert!(ws.projects.contains_key(&id("demo")));
    let lock = DependencyLock::from_toml_str(
        &read("config/dependencies.lock.toml"),
        "dependencies.lock.toml",
    )
    .unwrap();
    for (tool, version) in [
        ("codex", "0.174.0"),
        ("antigravity", "1.5.21"),
        ("qwen-code", "0.28.7"),
        ("opencode", "2.5.0"),
    ] {
        assert_eq!(lock.tools[tool].version.as_deref(), Some(version), "{tool}");
    }
}

#[test]
fn harness_tools_must_pin_a_version() {
    let text = read("config/dependencies.lock.toml").replace("version = \"0.174.0\"\n", "");
    let err = DependencyLock::from_toml_str(&text, "deps").unwrap_err();
    assert_issue(&err, "tools.codex.version", "must pin");
}

#[test]
fn every_preset_authorizes_against_the_example_machine() {
    let machine = machine();
    let ws = workspace_with_presets();
    for preset in PRESETS {
        let project = if preset == "local-only" {
            "private-demo"
        } else {
            "demo"
        };
        let eff = authorize(&ws, &machine, &id(project), &id(preset))
            .unwrap_or_else(|e| panic!("preset {preset}: {e}"));
        assert!(!eff.roles.is_empty(), "{preset}");
        assert!(eff.version.as_str().starts_with("sha256:"));
    }
}

#[test]
fn fixed_roles_resolve_default_routes_from_bindings() {
    let eff = authorize(
        &workspace_with_presets(),
        &machine(),
        &id("demo"),
        &id("feature"),
    )
    .unwrap();
    let lead = &eff.roles[&id("lead")];
    assert_eq!(
        lead.selection,
        RouteSelection::Fixed {
            profile: id("claude-lab"),
            route: id("claude-premium")
        }
    );
    // Repository path comes from the trusted machine config only.
    assert!(eff.limits.repository.is_some());
}

#[test]
fn plan_review_is_bounded_by_project_limits() {
    let mut ws = workspace_with_presets();
    ws.projects
        .get_mut(&id("demo"))
        .unwrap()
        .max_plan_review_rounds = 1;
    let eff = authorize(&ws, &machine(), &id("demo"), &id("adaptive")).unwrap();
    assert_eq!(eff.plan_review.max_rounds, 1);
}

#[test]
fn policy_version_changes_with_policy() {
    let machine = machine();
    let ws = workspace_with_presets();
    let a = authorize(&ws, &machine, &id("demo"), &id("feature")).unwrap();
    let again = authorize(&ws, &machine, &id("demo"), &id("feature")).unwrap();
    assert_eq!(a.version, again.version, "deterministic");
    let mut tighter = ws.clone();
    tighter.projects.get_mut(&id("demo")).unwrap().max_agents = 4;
    let b = authorize(&tighter, &machine, &id("demo"), &id("feature")).unwrap();
    assert_ne!(a.version, b.version);
}

// ---- bad: parsing ------------------------------------------------------------

#[test]
fn unsupported_schema_version_is_reported_before_field_errors() {
    let err = WorkspaceManifest::from_toml_str("schema_version = 2\n[future]\nx = 1\n", "ws")
        .unwrap_err();
    assert!(
        matches!(
            err,
            ConfigError::UnsupportedSchema {
                found: Some(2),
                supported: 1,
                ..
            }
        ),
        "{err}"
    );
    let err = WorkspaceManifest::from_toml_str("[projects]\n", "ws").unwrap_err();
    assert!(
        matches!(err, ConfigError::UnsupportedSchema { found: None, .. }),
        "{err}"
    );
}

#[test]
fn role_cannot_pick_its_own_account_or_endpoint() {
    for field in [
        "account_ref = \"someone-else\"",
        "endpoint = \"http://10.0.0.5:11434\"",
        "runtime = \"host\"",
    ] {
        let text = format!(
            "schema_version = 1\n[teams.t.roles.lead]\nprofile = \"claude-lab\"\nrole = \"coordinator\"\n{field}\n"
        );
        let err = WorkspaceManifest::from_toml_str(&text, "evil.toml").unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, ConfigError::Parse { .. }), "{msg}");
        assert!(msg.contains("unknown field"), "{msg}");
    }
}

#[test]
fn invalid_names_are_rejected_with_location() {
    let text =
        "schema_version = 1\n[teams.t.roles.lead]\nprofile = \"../root\"\nrole = \"coordinator\"\n";
    let err = WorkspaceManifest::from_toml_str(text, "ws").unwrap_err();
    assert!(err.to_string().contains("profile name"), "{err}");
}

// ---- bad: manifest validation ----------------------------------------------------

#[test]
fn manifest_validation_collects_all_issues() {
    let text = r#"
schema_version = 1
[projects.demo]
max_agents = 0
data_policy = "hybrid"
repository = "/home/me/demo"

[teams.t.roles.lead]
role = "coordinator"

[teams.t.roles.auto]
role = "developer"
routing = "auto"

[teams.u.roles.x]
role = "developer"
routing = "auto"
candidate_routes = ["r1"]
[teams.u.routing]
allowed_routes = ["r1"]
min_tier_simple = "premium"
min_tier_critical = "standard"
[teams.u.plan_review]
mode = "on"
"#;
    let err = WorkspaceManifest::from_toml_str(text, "ws").unwrap_err();
    assert_issue(&err, "projects.demo.max_agents", "at least 1");
    assert_issue(&err, "projects.demo.repository", "machine-specific");
    assert_issue(&err, "teams.t.roles.lead.profile", "needs `profile`");
    assert_issue(&err, "teams.t.roles.auto.candidate_routes", "at least one");
    assert_issue(&err, "teams.t.routing", "required");
    assert_issue(&err, "teams.u.routing", "must not decrease");
    assert_issue(&err, "teams.u.routing.min_tier_critical", "premium");
    assert_issue(
        &err,
        "teams.u.plan_review.candidate_routes",
        "reviewer candidate routes",
    );
}

#[test]
fn duplicate_preset_team_is_rejected() {
    let mut ws = workspace_with_presets();
    let rel = "swarms/feature.toml";
    let again = WorkspaceManifest::from_toml_str(&read(rel), rel).unwrap();
    let err = ws.merge_preset(again, rel).unwrap_err();
    assert_issue(&err, "teams.feature", "already defined");
}

// ---- bad: machine validation -----------------------------------------------------

#[test]
fn operator_api_must_bind_loopback() {
    let err = machine_with(|t| *t = t.replace("bind = \"127.0.0.1:0\"", "bind = \"0.0.0.0:7878\""))
        .unwrap_err();
    assert_issue(&err, "daemon.bind", "loopback");
}

#[test]
fn binding_errors_are_actionable() {
    let err = machine_with(|t| {
        *t = t
            .replace("runtime = \"isolated-codex\"", "runtime = \"missing-rt\"")
            .replace("account_ref = \"personal-google\"\n", "")
            .replace("harness = \"qwen-code\"", "harness = \"antigravity\"");
    })
    .unwrap_err();
    assert_issue(
        &err,
        "bindings.codex-lab.runtime",
        "add `[runtimes.missing-rt]`",
    );
    assert_issue(
        &err,
        "bindings.google-lab.account_ref",
        "opaque `account_ref`",
    );
    assert_issue(
        &err,
        "bindings.qwen-lab.harness",
        "cannot be bound to provider `local`",
    );
}

#[test]
fn local_inference_only_requires_private_endpoint() {
    let err =
        machine_with(|t| *t = t.replace("http://127.0.0.1:11434", "https://inference.example.com"))
            .unwrap_err();
    assert_issue(&err, "local_models.qwen-small.endpoint", "loopback/private");
    let err = machine_with(|t| {
        *t = t.replace("http://127.0.0.1:11434", "http://user:pw@127.0.0.1:11434")
    })
    .unwrap_err();
    assert_issue(&err, "local_models.qwen-small.endpoint", "credentials");
    machine_with(|t| *t = t.replace("http://127.0.0.1:11434", "http://192.168.1.20:11434"))
        .unwrap();
    machine_with(|t| *t = t.replace("http://127.0.0.1:11434", "http://gpu-box.lan:11434")).unwrap();
}

#[test]
fn route_rules() {
    let err = machine_with(|t| {
        *t = t
            .replacen("model_id = \"<verified Codex model ID>\"\ntier = \"premium\"\nbilling_mode = \"subscription\"\nrelative_cost = 3\nverified = false",
                "model_id = \"<verified Codex model ID>\"\ntier = \"premium\"\nbilling_mode = \"local\"\nrelative_cost = 3\nverified = true", 1)
            .replace("model_ref = \"qwen-small\"\ntier = \"economy\"", "model_ref = \"qwen-small\"\ncapabilities = [\"edit\"]\ntier = \"economy\"");
    })
    .unwrap_err();
    assert_issue(&err, "model_routes.codex-premium.model_id", "placeholder");
    assert_issue(&err, "model_routes.codex-premium.billing_mode", "\"local\"");
    assert_issue(&err, "model_routes.qwen-economy.capabilities", "exceed");
}

#[test]
fn local_only_machine_project_rejects_cloud_profiles() {
    let err = machine_with(|t| {
        *t = t.replace(
            "allowed_profiles = [\"qwen-lab\"]",
            "allowed_profiles = [\"qwen-lab\", \"claude-lab\"]",
        )
    })
    .unwrap_err();
    assert_issue(
        &err,
        "projects.private-demo.allowed_profiles",
        "local-only project cannot allow cloud profile `claude-lab`",
    );
}

// ---- bad: authorization ----------------------------------------------------------

#[test]
fn manifest_may_not_request_looser_limits() {
    let machine = machine();
    let mut ws = workspace_with_presets();
    {
        let demo = ws.projects.get_mut(&id("demo")).unwrap();
        demo.max_agents = 9;
        demo.allow_push = true;
        demo.max_estimated_api_usd_micros = 1;
        demo.allowed_profiles.push(id("stranger-lab"));
    }
    {
        let private = ws.projects.get_mut(&id("private-demo")).unwrap();
        private.data_policy = DataPolicy::Hybrid;
    }
    let err = authorize(&ws, &machine, &id("demo"), &id("feature")).unwrap_err();
    assert_issue(
        &err,
        "projects.demo.max_agents",
        "requests 9 but the machine maximum is 5",
    );
    assert_issue(&err, "projects.demo.allow_push", "requests `true`");
    assert_issue(
        &err,
        "projects.demo.max_estimated_api_usd_micros",
        "machine maximum is 0",
    );
    assert_issue(&err, "projects.demo.allowed_profiles", "`stranger-lab`");
    let err = authorize(&ws, &machine, &id("private-demo"), &id("local-only")).unwrap_err();
    assert_issue(&err, "projects.private-demo.data_policy", "local-only");
}

#[test]
fn unknown_project_or_team_is_reported() {
    let err = authorize(
        &workspace_with_presets(),
        &machine(),
        &id("nope"),
        &id("feature"),
    )
    .unwrap_err();
    assert_issue(&err, "projects.nope", "trusted machine config");
    let err = authorize(
        &workspace_with_presets(),
        &machine(),
        &id("demo"),
        &id("nope"),
    )
    .unwrap_err();
    assert_issue(&err, "teams.nope", "not defined");
}

#[test]
fn roles_are_limited_to_project_profiles_and_routes() {
    let machine = machine();
    let ws = workspace_with_presets();
    // The cloud-only feature team cannot run in the local-only project.
    let err = authorize(&ws, &machine, &id("private-demo"), &id("feature")).unwrap_err();
    assert_issue(
        &err,
        "teams.feature.roles.lead.profile",
        "not in projects.private-demo.allowed_profiles",
    );
    // Nor can the adaptive team's cloud candidate routes.
    let err = authorize(&ws, &machine, &id("private-demo"), &id("adaptive")).unwrap_err();
    assert_issue(
        &err,
        "teams.adaptive.roles.code_reviewer.candidate_routes",
        "`codex-premium`",
    );
}

#[test]
fn team_larger_than_max_agents_is_rejected() {
    let mut ws = workspace_with_presets();
    ws.projects.get_mut(&id("demo")).unwrap().max_agents = 3;
    let err = authorize(&ws, &machine(), &id("demo"), &id("hybrid")).unwrap_err();
    assert_issue(&err, "teams.hybrid.roles", "exceed max_agents = 3");
}

#[test]
fn cybersecurity_team_requires_project_permission() {
    let mut ws = workspace_with_presets();
    ws.projects
        .get_mut(&id("demo"))
        .unwrap()
        .allow_cybersecurity = false;
    let err = authorize(&ws, &machine(), &id("demo"), &id("cybersecurity")).unwrap_err();
    assert_issue(
        &err,
        "teams.cybersecurity.security.enabled",
        "does not allow cybersecurity",
    );
}

#[test]
fn pinned_route_must_belong_to_role_profile() {
    let mut ws = workspace_with_presets();
    let lead = ws
        .teams
        .get_mut(&id("feature"))
        .unwrap()
        .roles
        .get_mut(&id("lead"))
        .unwrap();
    lead.route = Some(id("codex-premium"));
    let err = authorize(&ws, &machine(), &id("demo"), &id("feature")).unwrap_err();
    assert_issue(
        &err,
        "teams.feature.roles.lead.route",
        "runs under profile `codex-lab`, not `claude-lab`",
    );
}

#[test]
fn authorization_rejects_unvalidated_fixed_role_without_profile() {
    // `authorize` must not silently drop a role even if the caller skipped
    // `WorkspaceManifest::validate` (e.g. a programmatically built manifest).
    let mut ws = workspace_with_presets();
    let lead = ws
        .teams
        .get_mut(&id("feature"))
        .unwrap()
        .roles
        .get_mut(&id("lead"))
        .unwrap();
    lead.profile = None;
    let err = authorize(&ws, &machine(), &id("demo"), &id("feature")).unwrap_err();
    assert_issue(&err, "teams.feature.roles.lead.profile", "needs `profile`");
}
