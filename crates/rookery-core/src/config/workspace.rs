//! Portable workspace manifest and team presets.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::{
    finish, parse_versioned, ConfigError, ConfigIssue, EfficiencyPolicy, ResiliencePolicy,
    SCHEMA_VERSION,
};
use crate::domain::plan::PlanReviewMode;
use crate::domain::provider::{BillingMode, ComplexityBand, DataPolicy, QualityTier};
use crate::domain::worker::RoleKind;
use crate::ids::{ProfileName, ProjectId, RoleName, RouteId, TeamName};

/// Plan approval policy (spec 6.5 `plan_approval`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlanApproval {
    /// Every plan revision needs explicit user approval (tightest).
    #[default]
    Manual,
    /// Complete low-risk plans may be auto-approved under trusted policy.
    RiskBased,
}

/// Per-project limits and permissions. Used in both files: the machine copy
/// is the maximum; the manifest copy is a request that may only be tighter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectPolicy {
    /// Profiles roles may use.
    #[serde(default)]
    pub allowed_profiles: Vec<ProfileName>,
    /// Model routes tasks may use.
    #[serde(default)]
    pub allowed_routes: Vec<RouteId>,
    /// Maximum concurrent workers.
    pub max_agents: u32,
    /// Maximum run wall time, minutes.
    #[serde(default = "d30")]
    pub max_minutes: u32,
    /// Maximum code-review rounds per task.
    #[serde(default = "d2")]
    pub max_code_review_rounds: u32,
    /// Maximum plan-review rounds per revision series.
    #[serde(default = "d2")]
    pub max_plan_review_rounds: u32,
    /// Maximum plan-review wall time, seconds.
    #[serde(default = "d300")]
    pub max_plan_review_seconds: u32,
    /// Plan approval policy.
    #[serde(default)]
    pub plan_approval: PlanApproval,
    /// Bounded restarts per worker.
    #[serde(default = "d1")]
    pub max_restarts_per_worker: u32,
    /// Billing modes allowed.
    #[serde(default = "default_billing_modes")]
    pub allowed_billing_modes: Vec<BillingMode>,
    /// Estimated metered API spend limit in USD micro-units. Default 0:
    /// subscription/local only until explicitly enabled.
    #[serde(default)]
    pub max_estimated_api_usd_micros: u64,
    /// Allow automatic route escalation within budget.
    #[serde(default)]
    pub allow_auto_model_escalation: bool,
    /// Data destinations policy (required: no implicit default).
    pub data_policy: DataPolicy,
    /// Allow `git push` (still requires approval per operation).
    #[serde(default)]
    pub allow_push: bool,
    /// Allow deployments (still requires approval per operation).
    #[serde(default)]
    pub allow_deploy: bool,
    /// Allow `--mode cybersecurity` runs (still requires an approved scope).
    #[serde(default)]
    pub allow_cybersecurity: bool,
    /// Verified local checkout path. Machine config only.
    #[serde(default)]
    pub repository: Option<PathBuf>,
    /// Failover and retry policy (absent: resilience off).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resilience: Option<ResiliencePolicy>,
}

fn d1() -> u32 {
    1
}
fn d2() -> u32 {
    2
}
fn d30() -> u32 {
    30
}
fn d300() -> u32 {
    300
}
fn default_billing_modes() -> Vec<BillingMode> {
    vec![BillingMode::Subscription, BillingMode::Local]
}

impl ProjectPolicy {
    pub(crate) fn validate_common(&self, path: &str, issues: &mut Vec<ConfigIssue>) {
        if self.max_agents == 0 {
            issues.push(ConfigIssue::new(
                format!("{path}.max_agents"),
                "must be at least 1",
            ));
        }
        if self.max_minutes == 0 {
            issues.push(ConfigIssue::new(
                format!("{path}.max_minutes"),
                "must be at least 1",
            ));
        }
        if self.allowed_billing_modes.is_empty() {
            issues.push(ConfigIssue::new(
                format!("{path}.allowed_billing_modes"),
                "must list at least one of \"subscription\", \"api\", \"local\"",
            ));
        }
        if self.data_policy == DataPolicy::LocalOnly
            && self
                .allowed_billing_modes
                .iter()
                .any(|b| *b != BillingMode::Local)
        {
            issues.push(ConfigIssue::new(
                format!("{path}.allowed_billing_modes"),
                "a local-only project may only allow billing mode \"local\"",
            ));
        }
        if let Some(r) = &self.resilience {
            r.validate(&format!("{path}.resilience"), issues);
        }
        for (field, list) in [
            ("allowed_profiles", dup(&self.allowed_profiles)),
            ("allowed_routes", dup(&self.allowed_routes)),
        ] {
            if let Some(d) = list {
                issues.push(ConfigIssue::new(
                    format!("{path}.{field}"),
                    format!("duplicate entry `{d}`"),
                ));
            }
        }
    }
}

fn dup<T: Ord + std::fmt::Display>(items: &[T]) -> Option<String> {
    let mut seen = std::collections::BTreeSet::new();
    items
        .iter()
        .find(|i| !seen.insert(*i))
        .map(|i| i.to_string())
}

/// How a role obtains its route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RoleRouting {
    /// Fixed profile; its default (or pinned) route.
    #[default]
    Fixed,
    /// Router selects from `candidate_routes` per task.
    Auto,
}

/// A role in a team preset. Deliberately has no account/endpoint/executable
/// fields: unknown fields are rejected so a repository cannot pick identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleSpec {
    /// Role kind.
    pub role: RoleKind,
    /// Logical profile (fixed routing).
    #[serde(default)]
    pub profile: Option<ProfileName>,
    /// Routing mode.
    #[serde(default)]
    pub routing: RoleRouting,
    /// Explicit route pin (fixed routing only).
    #[serde(default)]
    pub route: Option<RouteId>,
    /// Candidate routes (auto routing only).
    #[serde(default)]
    pub candidate_routes: Vec<RouteId>,
}

/// Routing strategy (spec 6.10.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RoutingStrategy {
    /// Cheapest qualified route first.
    #[default]
    CostFirst,
    /// Weighted cost/latency/quality when metrics exist.
    Balanced,
    /// Validated quality first.
    QualityFirst,
    /// Explicit/pinned routes only.
    Pinned,
}

/// Complexity classifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ClassifierKind {
    /// Deterministic rules.
    #[default]
    Rules,
    /// Optional bounded classifier model (approved route/budget only).
    Model,
}

/// Team routing policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamRouting {
    /// Strategy.
    #[serde(default)]
    pub strategy: RoutingStrategy,
    /// Routes the team may use.
    pub allowed_routes: Vec<RouteId>,
    /// Max escalations per task.
    #[serde(default = "d1")]
    pub max_escalations_per_task: u32,
    /// Classifier.
    #[serde(default)]
    pub classifier: ClassifierKind,
    /// Minimum tier for simple tasks.
    #[serde(default = "economy")]
    pub min_tier_simple: QualityTier,
    /// Minimum tier for moderate tasks.
    #[serde(default = "standard")]
    pub min_tier_moderate: QualityTier,
    /// Minimum tier for complex tasks.
    #[serde(default = "premium")]
    pub min_tier_complex: QualityTier,
    /// Minimum tier for critical tasks.
    #[serde(default = "premium")]
    pub min_tier_critical: QualityTier,
}

fn economy() -> QualityTier {
    QualityTier::Economy
}
fn standard() -> QualityTier {
    QualityTier::Standard
}
fn premium() -> QualityTier {
    QualityTier::Premium
}

impl TeamRouting {
    /// Minimum tier for a complexity band.
    pub fn min_tier(&self, band: ComplexityBand) -> QualityTier {
        match band {
            ComplexityBand::Simple => self.min_tier_simple,
            ComplexityBand::Moderate => self.min_tier_moderate,
            ComplexityBand::Complex => self.min_tier_complex,
            ComplexityBand::Critical => self.min_tier_critical,
        }
    }
}

/// Plan-review configuration (spec 6.11.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanReviewConfig {
    /// Mode.
    #[serde(default)]
    pub mode: PlanReviewMode,
    /// In `auto`, review plans at or above this complexity.
    #[serde(default = "complex")]
    pub auto_min_complexity: ComplexityBand,
    /// In `auto`, review ambiguous goals.
    #[serde(default = "yes")]
    pub auto_on_ambiguous_goal: bool,
    /// Max reviewer rounds.
    #[serde(default = "d2")]
    pub max_rounds: u32,
    /// Max wall time, seconds.
    #[serde(default = "d300")]
    pub max_wall_seconds: u32,
    /// Reviewer candidate routes.
    #[serde(default)]
    pub candidate_routes: Vec<RouteId>,
    /// Prefer a provider distinct from the planning lead.
    #[serde(default = "yes")]
    pub prefer_distinct_provider: bool,
    /// Allow the reviewer to use the same model as the lead.
    #[serde(default)]
    pub allow_same_model: bool,
}

impl Default for PlanReviewConfig {
    fn default() -> Self {
        Self {
            mode: PlanReviewMode::Off,
            auto_min_complexity: ComplexityBand::Complex,
            auto_on_ambiguous_goal: true,
            max_rounds: 2,
            max_wall_seconds: 300,
            candidate_routes: Vec::new(),
            prefer_distinct_provider: true,
            allow_same_model: false,
        }
    }
}

fn complex() -> ComplexityBand {
    ComplexityBand::Complex
}
fn yes() -> bool {
    true
}

/// Cybersecurity preset defaults (spec 6.12.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecurityPresetConfig {
    /// Whether the team is a cybersecurity team.
    #[serde(default)]
    pub enabled: bool,
    /// Prefer verified specialist routes.
    #[serde(default = "yes")]
    pub prefer_verified_specialists: bool,
    /// Prefer local routes for sensitive data.
    #[serde(default = "yes")]
    pub prefer_local_for_sensitive_data: bool,
    /// Allow qualified local fallback.
    #[serde(default = "yes")]
    pub allow_qualified_local_fallback: bool,
    /// Require an approved scope.
    #[serde(default = "yes")]
    pub require_scope: bool,
    /// Require independent review for high-risk tasks.
    #[serde(default = "yes")]
    pub require_review_for_high_risk: bool,
}

/// A team preset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamPreset {
    /// Description.
    #[serde(default)]
    pub description: Option<String>,
    /// Roles keyed by role name.
    pub roles: BTreeMap<RoleName, RoleSpec>,
    /// Routing policy (required if any role uses auto routing).
    #[serde(default)]
    pub routing: Option<TeamRouting>,
    /// Plan-review configuration (default: off).
    #[serde(default)]
    pub plan_review: Option<PlanReviewConfig>,
    /// Cybersecurity configuration.
    #[serde(default)]
    pub security: Option<SecurityPresetConfig>,
    /// Token-economy settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efficiency: Option<EfficiencyPolicy>,
}

/// Portable workspace manifest (`workspace.toml`, `swarms/*.toml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceManifest {
    /// Must equal [`SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Requested project policies.
    #[serde(default)]
    pub projects: BTreeMap<ProjectId, ProjectPolicy>,
    /// Team presets.
    #[serde(default)]
    pub teams: BTreeMap<TeamName, TeamPreset>,
}

impl WorkspaceManifest {
    /// Parse and validate a manifest.
    pub fn from_toml_str(text: &str, source_name: &str) -> Result<Self, ConfigError> {
        let manifest: Self = parse_versioned(text, source_name)?;
        manifest.validate(source_name)?;
        Ok(manifest)
    }

    /// Validate self-contained rules (cross-file rules live in [`super::authorize`]).
    pub fn validate(&self, source_name: &str) -> Result<(), ConfigError> {
        let mut issues = Vec::new();
        if self.schema_version != SCHEMA_VERSION {
            issues.push(ConfigIssue::new(
                "schema_version",
                format!("must be {SCHEMA_VERSION}"),
            ));
        }
        for (id, project) in &self.projects {
            let path = format!("projects.{id}");
            project.validate_common(&path, &mut issues);
            if project.repository.is_some() {
                issues.push(ConfigIssue::new(
                    format!("{path}.repository"),
                    "machine-specific paths do not belong in a portable manifest; set it in the machine config",
                ));
            }
        }
        for (name, team) in &self.teams {
            validate_team(&format!("teams.{name}"), team, &mut issues);
        }
        finish(source_name, issues)
    }

    /// Add the teams of a preset file. Duplicate team names are an error.
    pub fn merge_preset(
        &mut self,
        preset: WorkspaceManifest,
        source_name: &str,
    ) -> Result<(), ConfigError> {
        let mut issues = Vec::new();
        if !preset.projects.is_empty() {
            issues.push(ConfigIssue::new(
                "projects",
                "team preset files must not define projects",
            ));
        }
        for name in preset.teams.keys() {
            if self.teams.contains_key(name) {
                issues.push(ConfigIssue::new(
                    format!("teams.{name}"),
                    "team is already defined by the workspace manifest",
                ));
            }
        }
        finish(source_name, issues)?;
        self.teams.extend(preset.teams);
        Ok(())
    }
}

fn validate_team(path: &str, team: &TeamPreset, issues: &mut Vec<ConfigIssue>) {
    if team.roles.is_empty() {
        issues.push(ConfigIssue::new(
            format!("{path}.roles"),
            "a team needs at least one role",
        ));
    }
    if let Some(e) = &team.efficiency {
        e.validate(&format!("{path}.efficiency"), issues);
    }
    let mut has_auto = false;
    for (name, role) in &team.roles {
        let rp = format!("{path}.roles.{name}");
        match role.routing {
            RoleRouting::Fixed => {
                if role.profile.is_none() {
                    issues.push(ConfigIssue::new(
                        format!("{rp}.profile"),
                        "a fixed role needs `profile`; or set `routing = \"auto\"` with `candidate_routes`",
                    ));
                }
                if !role.candidate_routes.is_empty() {
                    issues.push(ConfigIssue::new(
                        format!("{rp}.candidate_routes"),
                        "only valid with `routing = \"auto\"`; use `route` to pin a fixed role",
                    ));
                }
            }
            RoleRouting::Auto => {
                has_auto = true;
                if role.candidate_routes.is_empty() {
                    issues.push(ConfigIssue::new(
                        format!("{rp}.candidate_routes"),
                        "an auto-routed role needs at least one candidate route",
                    ));
                }
                if role.profile.is_some() || role.route.is_some() {
                    issues.push(ConfigIssue::new(
                        rp.clone(),
                        "an auto-routed role must not set `profile` or `route`; the route determines the profile",
                    ));
                }
                if let Some(routing) = &team.routing {
                    for r in &role.candidate_routes {
                        if !routing.allowed_routes.contains(r) {
                            issues.push(ConfigIssue::new(
                                format!("{rp}.candidate_routes"),
                                format!("route `{r}` is not in `{path}.routing.allowed_routes`"),
                            ));
                        }
                    }
                }
            }
        }
    }
    if has_auto && team.routing.is_none() {
        issues.push(ConfigIssue::new(
            format!("{path}.routing"),
            "required because a role uses `routing = \"auto\"`",
        ));
    }
    if let Some(routing) = &team.routing {
        let rp = format!("{path}.routing");
        if routing.allowed_routes.is_empty() {
            issues.push(ConfigIssue::new(
                format!("{rp}.allowed_routes"),
                "must not be empty",
            ));
        }
        let tiers = [
            routing.min_tier_simple,
            routing.min_tier_moderate,
            routing.min_tier_complex,
            routing.min_tier_critical,
        ];
        if tiers.windows(2).any(|w| w[0] > w[1]) {
            issues.push(ConfigIssue::new(
                rp.clone(),
                "minimum tiers must not decrease from simple → moderate → complex → critical",
            ));
        }
        if routing.min_tier_critical != QualityTier::Premium {
            issues.push(ConfigIssue::new(
                format!("{rp}.min_tier_critical"),
                "critical tasks require \"premium\"",
            ));
        }
    }
    if let Some(review) = &team.plan_review {
        let rp = format!("{path}.plan_review");
        if review.mode != PlanReviewMode::Off && review.candidate_routes.is_empty() {
            issues.push(ConfigIssue::new(
                format!("{rp}.candidate_routes"),
                "review mode is not \"off\", so list reviewer candidate routes",
            ));
        }
        if review.max_rounds == 0 {
            issues.push(ConfigIssue::new(
                format!("{rp}.max_rounds"),
                "must be at least 1",
            ));
        }
    }
}
