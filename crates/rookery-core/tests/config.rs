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

// ---- resilience, efficiency, pools, usage caps -------------------------------

use rookery_core::config::{
    AccountPool, EfficiencyPolicy, EfficiencyProfile, FailoverStrategy, ResiliencePolicy, UsageCap,
    WorkspaceManifest as Manifest,
};

const SECOND_CLAUDE: &str = "\n[bindings.claude-lab-2]\nprovider = \"claude\"\nharness = \"claude-code\"\nruntime = \"isolated-claude\"\naccount_ref = \"second-claude\"\n";

/// Example machine plus a second claude binding and a pool over both.
fn pooled(pool_body: &str) -> Result<MachineConfig, ConfigError> {
    machine_with(|t| {
        t.push_str(SECOND_CLAUDE);
        t.push_str("\n[account_pools.claude-main]\n");
        t.push_str(pool_body);
    })
}

const GOOD_POOL: &str = "provider = \"claude\"\nmembers = [\"claude-lab\", \"claude-lab-2\"]\nterms_acknowledged = true\n";

#[test]
fn resilience_defaults_match_spec() {
    let r: ResiliencePolicy = toml::from_str("").unwrap();
    assert_eq!(r, ResiliencePolicy::default());
    assert!(!r.enabled);
    assert_eq!(r.strategy, FailoverStrategy::ClosestQualified);
    assert!(r.allow_cross_provider && r.allow_local_fallback && r.respect_strict_pins);
    assert_eq!(r.max_failovers_per_task, 2);
    assert_eq!(r.max_failovers_per_run, 8);
    assert_eq!(r.max_transient_retries, 2);
    assert_eq!(r.retry_initial_ms, 1000);
    assert_eq!(r.retry_max_ms, 30_000);
    assert_eq!(r.min_cooldown_seconds, 60);
    assert_eq!(r.recheck_capacity_seconds, 60);
    assert!(r.resume_blocked_on_capacity);
    let e: EfficiencyPolicy = toml::from_str("").unwrap();
    assert_eq!(e, EfficiencyPolicy::default());
    assert_eq!(e.profile, EfficiencyProfile::Balanced);
    assert!(e.event_driven && !e.local_embeddings);
    assert_eq!(e.max_repeated_calls_without_progress, 2);
    assert_eq!((e.context_target_percent, e.warn_budget_percent), (70, 80));
    assert_eq!(e.max_parallel_turns, None);
    assert_eq!(e.effective_ceiling(), 4);
    let p: AccountPool = toml::from_str("provider = \"claude\"\nmembers = []").unwrap();
    assert_eq!(p.switch_threshold, 0.98);
    assert!(p.in_session && !p.terms_acknowledged);
    let cap: UsageCap = toml::from_str("max_fraction = 0.5").unwrap();
    assert!(!cap.allow_unknown_usage);
    assert!(toml::from_str::<ResiliencePolicy>("bogus = 1").is_err());
}

#[test]
fn efficiency_effective_ceiling_takes_min() {
    let mk = |profile, turns| EfficiencyPolicy {
        profile,
        max_parallel_turns: turns,
        ..Default::default()
    };
    assert_eq!(
        mk(EfficiencyProfile::Quality, Some(3)).effective_ceiling(),
        3
    );
    assert_eq!(
        mk(EfficiencyProfile::Economy, Some(6)).effective_ceiling(),
        2
    );
    assert_eq!(mk(EfficiencyProfile::Quality, None).effective_ceiling(), 8);
    assert_eq!(mk(EfficiencyProfile::Economy, None).effective_ceiling(), 2);
}

fn team_with(extra: &str) -> Result<Manifest, ConfigError> {
    let mut text = read("swarms/feature.toml");
    text.push_str(extra);
    Manifest::from_toml_str(&text, "feature")
}

#[test]
fn invalid_percent_rejected() {
    for (field, v) in [
        ("context_target_percent", 0),
        ("context_target_percent", 101),
        ("warn_budget_percent", 0),
        ("warn_budget_percent", 101),
    ] {
        let err = team_with(&format!("\n[teams.feature.efficiency]\n{field} = {v}\n")).unwrap_err();
        assert_issue(
            &err,
            &format!("teams.feature.efficiency.{field}"),
            "1..=100",
        );
    }
    assert!(team_with(
        "\n[teams.feature.efficiency]\ncontext_target_percent = 100\nwarn_budget_percent = 1\n"
    )
    .is_ok());
}

#[test]
fn retry_bounds_are_validated() {
    let mut ws = workspace();
    ws.projects.get_mut(&id("demo")).unwrap().resilience = Some(ResiliencePolicy {
        retry_initial_ms: 5000,
        retry_max_ms: 1000,
        ..Default::default()
    });
    let err = ws.validate("ws").unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.retry_initial_ms",
        "retry_max_ms",
    );
}

#[test]
fn pool_validation() {
    let m = pooled(GOOD_POOL).unwrap();
    assert_eq!(m.account_pools.len(), 1);

    let err =
        pooled("provider = \"claude\"\nmembers = [\"claude-lab\"]\nterms_acknowledged = true\n")
            .unwrap_err();
    assert_issue(&err, "account_pools.claude-main.members", "at least 2");

    let err = pooled("provider = \"claude\"\nmembers = [\"claude-lab\", \"codex-lab\"]\nterms_acknowledged = true\n")
        .unwrap_err();
    assert_issue(
        &err,
        "account_pools.claude-main.members",
        "not the pool's `claude`",
    );

    let err = pooled("provider = \"claude\"\nmembers = [\"claude-lab\", \"qwen-lab\"]\nterms_acknowledged = true\n")
        .unwrap_err();
    assert_issue(&err, "account_pools.claude-main.members", "local binding");

    let err = pooled(
        "provider = \"claude\"\nmembers = [\"claude-lab\", \"nope\"]\nterms_acknowledged = true\n",
    )
    .unwrap_err();
    assert_issue(
        &err,
        "account_pools.claude-main.members",
        "not defined in `[bindings]`",
    );

    let err = machine_with(|t| {
        t.push_str(SECOND_CLAUDE);
        t.push_str("\n[account_pools.a]\nprovider = \"claude\"\nmembers = [\"claude-lab\", \"claude-lab-2\"]\nterms_acknowledged = true\n");
        t.push_str("\n[account_pools.b]\nprovider = \"claude\"\nmembers = [\"claude-lab-2\", \"claude-lab\"]\nterms_acknowledged = true\n");
    })
    .unwrap_err();
    assert_issue(&err, "account_pools.b.members", "at most one pool");

    let err = pooled("provider = \"claude\"\nmembers = [\"claude-lab\", \"claude-lab-2\"]\n")
        .unwrap_err();
    assert_issue(
        &err,
        "account_pools.claude-main.terms_acknowledged",
        "must be `true`",
    );

    for bad in ["0.0", "1.5", "nan"] {
        let err = pooled(&format!("{GOOD_POOL}switch_threshold = {bad}\n")).unwrap_err();
        assert_issue(&err, "account_pools.claude-main.switch_threshold", "(0, 1]");
    }
}

#[test]
fn manifest_cannot_loosen_resilience() {
    let set_machine = |max: Option<ResiliencePolicy>| {
        let mut m = machine();
        m.projects.get_mut(&id("demo")).unwrap().resilience = max;
        m
    };
    let mk_ws = |req: Option<ResiliencePolicy>| {
        let mut ws = workspace_with_presets();
        ws.projects.get_mut(&id("demo")).unwrap().resilience = req;
        ws
    };
    let machine_cap = ResiliencePolicy {
        enabled: true,
        max_failovers_per_task: 1,
        ..Default::default()
    };
    // Looser request: rejected, never silently clamped.
    let err = authorize(
        &mk_ws(Some(ResiliencePolicy {
            enabled: true,
            max_failovers_per_task: 5,
            ..Default::default()
        })),
        &set_machine(Some(machine_cap.clone())),
        &id("demo"),
        &id("feature"),
    )
    .unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.max_failovers_per_task",
        "requests 5 but the machine maximum is 1",
    );
    // Silent manifest inherits the machine value; a tighter one wins.
    let eff = authorize(
        &mk_ws(None),
        &set_machine(Some(machine_cap.clone())),
        &id("demo"),
        &id("feature"),
    )
    .unwrap();
    assert_eq!(eff.limits.resilience.unwrap().max_failovers_per_task, 1);
    let tighter = ResiliencePolicy {
        enabled: false,
        allow_cross_provider: false,
        max_failovers_per_task: 0,
        ..machine_cap.clone()
    };
    let eff = authorize(
        &mk_ws(Some(tighter.clone())),
        &set_machine(Some(machine_cap)),
        &id("demo"),
        &id("feature"),
    )
    .unwrap();
    assert_eq!(eff.limits.resilience, Some(tighter));
    // Machine without a resilience section is "off": a manifest cannot enable it.
    let err = authorize(
        &mk_ws(Some(ResiliencePolicy {
            enabled: true,
            ..Default::default()
        })),
        &set_machine(None),
        &id("demo"),
        &id("feature"),
    )
    .unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.enabled",
        "machine policy has `false`",
    );
    let err = authorize(
        &mk_ws(Some(ResiliencePolicy {
            respect_strict_pins: false,
            ..Default::default()
        })),
        &set_machine(None),
        &id("demo"),
        &id("feature"),
    )
    .unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.respect_strict_pins",
        "machine policy has `true`",
    );
}

#[test]
fn usage_cap_validation_and_switch_point() {
    for bad in ["0.0", "1.5", "nan", "-0.1"] {
        let err = machine_with(|t| {
            *t = t.replace(
                "default_route = \"claude-premium\"\n",
                &format!(
                    "default_route = \"claude-premium\"\nusage_cap = {{ max_fraction = {bad} }}\n"
                ),
            )
        })
        .unwrap_err();
        assert_issue(&err, "bindings.claude-lab.usage_cap.max_fraction", "(0, 1]");
    }
    let err = machine_with(|t| {
        *t = t.replace(
            "default_route = \"qwen-economy\"\n",
            "default_route = \"qwen-economy\"\nusage_cap = { max_fraction = 0.5 }\n",
        )
    })
    .unwrap_err();
    assert_issue(&err, "bindings.qwen-lab.usage_cap", "no provider quota");

    let uncapped = machine().bindings[&id::<rookery_core::ids::ProfileName>("claude-lab")].clone();
    assert_eq!(uncapped.effective_cap(), 1.0);
    let pool: AccountPool = toml::from_str(GOOD_POOL).unwrap();
    assert_eq!(pool.switch_point(&uncapped), 0.98);
    let capped = |f: f64| {
        let mut b = uncapped.clone();
        b.usage_cap = Some(UsageCap {
            max_fraction: f,
            allow_unknown_usage: false,
        });
        b
    };
    assert_eq!(capped(0.9).effective_cap(), 0.9);
    assert_eq!(pool.switch_point(&capped(0.9)), 0.9);
    assert_eq!(pool.switch_point(&capped(0.99)), 0.98);
}

#[test]
fn existing_binding_digest_unchanged_without_cap() {
    let m = machine();
    let b = &m.bindings[&id::<rookery_core::ids::ProfileName>("claude-lab")];
    assert_eq!(
        serde_json::to_string(b).unwrap(),
        r#"{"provider":"claude","harness":"claude-code","runtime":"isolated-claude","account_ref":"personal-claude","model_ref":null,"default_route":"claude-premium","executable":null}"#
    );
}

#[test]
fn existing_policy_digest_unchanged() {
    // Computed at base commit fca26b2, before this configuration existed.
    let expected = [
        (
            "feature",
            "sha256:52e896b1d28e65e7885cc55fbf5d10679d3a917e587b1e715aadc2262fbc3d68",
        ),
        (
            "adaptive",
            "sha256:98a6d2328b9b13831571f1c168d2389b6f63e58919f6edec70a510c7bf15791c",
        ),
        (
            "hybrid",
            "sha256:76af2c27eecc55ff2b00d7ad6ccf5fa16bc62cff47aea757753b5d7867b91ed0",
        ),
        (
            "local-only",
            "sha256:7aa1b0fd8e59d0a289316aaeefb15f23557e0dc8503a76e1dcb0a519b0e310e2",
        ),
        (
            "cybersecurity",
            "sha256:14082fb9df9bc779849803714f252eab7290794ab750bdad9bb981215b841351",
        ),
    ];
    let machine = machine();
    let ws = workspace_with_presets();
    for (preset, digest) in expected {
        let project = if preset == "local-only" {
            "private-demo"
        } else {
            "demo"
        };
        let eff = authorize(&ws, &machine, &id(project), &id(preset)).unwrap();
        assert_eq!(eff.version.as_str(), digest, "{preset}");
    }
}

#[test]
fn new_sections_change_the_policy_digest() {
    let machine = machine();
    let base = authorize(
        &workspace_with_presets(),
        &machine,
        &id("demo"),
        &id("feature"),
    )
    .unwrap();
    let mut ws = workspace_with_presets();
    ws.teams.get_mut(&id("feature")).unwrap().efficiency = Some(EfficiencyPolicy::default());
    let eff = authorize(&ws, &machine, &id("demo"), &id("feature")).unwrap();
    assert_ne!(eff.version, base.version);
    assert_eq!(eff.efficiency, Some(EfficiencyPolicy::default()));
}

#[test]
fn example_machine_pool_and_cap_comments_are_valid_when_enabled() {
    let text = read("config/machine.example.toml");
    assert!(text.contains("# [account_pools.claude-main]"));
    assert!(text.contains("# usage_cap = "));
    // Uncomment the opt-in examples (and add the second member they name).
    let mut enabled = text
        .replace("# usage_cap = { max_fraction = 0.9 }", "usage_cap = { max_fraction = 0.9 }")
        .replace("# [account_pools.claude-main]", "[account_pools.claude-main]")
        .replace("# provider = \"claude\"\n# members", "provider = \"claude\"\nmembers")
        .replace("# switch_threshold = 0.98", "switch_threshold = 0.98")
        .replace("# in_session = true", "in_session = true")
        .replace("# terms_acknowledged = true", "terms_acknowledged = true")
        .replace("# [projects.demo.resilience]\n# enabled = true\n# max_failovers_per_task = 2\n# max_failovers_per_run = 8", "[projects.demo.resilience]\nenabled = true\nmax_failovers_per_task = 2\nmax_failovers_per_run = 8");
    enabled.push_str(SECOND_CLAUDE);
    let m = MachineConfig::from_toml_str(&enabled, "enabled").unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(m.account_pools.len(), 1);
    assert!(m.projects[&id("demo")].resilience.as_ref().unwrap().enabled);
    // And the shipped example carries no pool unless the operator opts in.
    assert!(machine().account_pools.is_empty());
}

#[test]
fn manifest_timing_fields_only_less_aggressive() {
    let machine_policy = ResiliencePolicy {
        enabled: true,
        resume_blocked_on_capacity: false,
        ..Default::default()
    };
    let run = |req: ResiliencePolicy| {
        let mut m = machine();
        m.projects.get_mut(&id("demo")).unwrap().resilience = Some(machine_policy.clone());
        let mut ws = workspace_with_presets();
        ws.projects.get_mut(&id("demo")).unwrap().resilience = Some(req);
        authorize(&ws, &m, &id("demo"), &id("feature"))
    };
    let base = machine_policy.clone();
    type Edit = fn(&mut ResiliencePolicy, bool);
    // (field, edit(req, loosen)): loosen=true moves toward more aggressive.
    let cases: [(&str, Edit); 5] = [
        ("min_cooldown_seconds", |p, l| {
            p.min_cooldown_seconds = if l { 30 } else { 120 }
        }),
        ("recheck_capacity_seconds", |p, l| {
            p.recheck_capacity_seconds = if l { 30 } else { 120 }
        }),
        ("retry_initial_ms", |p, l| {
            p.retry_initial_ms = if l { 500 } else { 2000 }
        }),
        ("retry_max_ms", |p, l| {
            p.retry_max_ms = if l { 10_000 } else { 60_000 }
        }),
        ("max_transient_retries", |p, l| {
            p.max_transient_retries = if l { 3 } else { 1 }
        }),
    ];
    for (field, edit) in cases {
        let mut tight = base.clone();
        edit(&mut tight, false);
        let eff = run(tight.clone()).unwrap_or_else(|e| panic!("{field}: {e}"));
        assert_eq!(eff.limits.resilience, Some(tight), "{field}");
        let mut loose = base.clone();
        edit(&mut loose, true);
        let err = run(loose).unwrap_err();
        assert_issue(
            &err,
            &format!("projects.demo.resilience.{field}"),
            "requests",
        );
    }
    // Equal values are fine.
    assert!(run(base.clone()).is_ok());
    // Cannot turn resume on when the machine has it off; can turn it off elsewhere.
    let err = run(ResiliencePolicy {
        resume_blocked_on_capacity: true,
        ..base.clone()
    })
    .unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.resume_blocked_on_capacity",
        "machine policy has `false`",
    );
    // Cannot drop strict pins when the machine respects them.
    let err = run(ResiliencePolicy {
        respect_strict_pins: false,
        ..base
    })
    .unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.respect_strict_pins",
        "machine policy has `true`",
    );
}

#[test]
fn handoff_threshold_is_validated_and_manifest_may_only_lower_it() {
    assert!((ResiliencePolicy::default().handoff_threshold - 0.95).abs() < f64::EPSILON);
    let machine_with = |t: Option<ResiliencePolicy>| {
        let mut m = machine();
        m.projects.get_mut(&id("demo")).unwrap().resilience = t;
        m
    };
    let ws_with = |t: Option<ResiliencePolicy>| {
        let mut ws = workspace_with_presets();
        ws.projects.get_mut(&id("demo")).unwrap().resilience = t;
        ws
    };
    let cap = ResiliencePolicy {
        enabled: true,
        handoff_threshold: 0.9,
        ..Default::default()
    };
    // A higher manifest value is looser: an error, never a silent clamp.
    let err = authorize(
        &ws_with(Some(ResiliencePolicy {
            enabled: true,
            handoff_threshold: 0.99,
            ..Default::default()
        })),
        &machine_with(Some(cap.clone())),
        &id("demo"),
        &id("feature"),
    )
    .unwrap_err();
    assert_issue(
        &err,
        "projects.demo.resilience.handoff_threshold",
        "machine",
    );
    // A lower manifest value wins.
    let lower = ResiliencePolicy {
        handoff_threshold: 0.5,
        ..cap.clone()
    };
    let eff = authorize(
        &ws_with(Some(lower.clone())),
        &machine_with(Some(cap)),
        &id("demo"),
        &id("feature"),
    )
    .unwrap();
    assert_eq!(eff.limits.resilience, Some(lower));
    // Out of range and non-finite values are rejected at validation.
    for bad in [0.0, 1.5, f64::NAN, -0.2] {
        let err = ws_with(Some(ResiliencePolicy {
            handoff_threshold: bad,
            ..Default::default()
        }))
        .validate("ws")
        .unwrap_err();
        assert_issue(
            &err,
            "projects.demo.resilience.handoff_threshold",
            "finite number in (0, 1]",
        );
    }
}
