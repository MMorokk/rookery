//! Conservative merge of a portable manifest with trusted machine policy.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{
    finish, ConfigError, ConfigIssue, MachineConfig, PlanApproval, PlanReviewConfig, ProjectPolicy,
    RoleRouting, SecurityPresetConfig, TeamRouting, WorkspaceManifest,
};
use crate::digest::ContentDigest;
use crate::domain::provider::DataPolicy;
use crate::domain::worker::RoleKind;
use crate::ids::{ProfileName, ProjectId, RoleName, RouteId, TeamName};

/// How a resolved role obtains its route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "routing", rename_all = "snake_case")]
pub enum RouteSelection {
    /// Fixed profile and route (pin or the binding's default route).
    Fixed {
        /// Profile.
        profile: ProfileName,
        /// Route.
        route: RouteId,
    },
    /// Router picks per task among these candidates.
    Auto {
        /// Candidates (all authorized).
        candidates: Vec<RouteId>,
    },
}

/// A role after authorization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedRole {
    /// Kind.
    pub kind: RoleKind,
    /// Route selection.
    pub selection: RouteSelection,
}

/// The effective, authorized policy for one project + team. Contains no
/// secrets; safe to print in `--dry-run` output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectivePolicy {
    /// Project.
    pub project: ProjectId,
    /// Team.
    pub team: TeamName,
    /// Effective limits (never looser than the machine policy).
    pub limits: ProjectPolicy,
    /// Resolved roles.
    pub roles: BTreeMap<RoleName, ResolvedRole>,
    /// Team routing policy.
    pub routing: Option<TeamRouting>,
    /// Plan review (bounded by project limits).
    pub plan_review: PlanReviewConfig,
    /// Security preset.
    pub security: Option<SecurityPresetConfig>,
    /// Digest of everything above; plan digests and routing decisions
    /// reference it as the applied policy version.
    pub version: ContentDigest,
}

#[derive(Serialize)]
struct VersionInput<'a> {
    project: &'a ProjectId,
    team: &'a TeamName,
    limits: &'a ProjectPolicy,
    roles: &'a BTreeMap<RoleName, ResolvedRole>,
    routing: &'a Option<TeamRouting>,
    plan_review: &'a PlanReviewConfig,
    security: &'a Option<SecurityPresetConfig>,
}

const SOURCE: &str = "policy authorization";

/// Authorize `team` of `project` in `manifest` against `machine`.
///
/// The manifest may only request equal or tighter permissions than the
/// machine policy; any looser request is an error (never silently dropped).
/// Roles name logical profiles/routes only; account, runtime and endpoint
/// come from the machine bindings.
pub fn authorize(
    manifest: &WorkspaceManifest,
    machine: &MachineConfig,
    project: &ProjectId,
    team: &TeamName,
) -> Result<EffectivePolicy, ConfigError> {
    let mut issues = Vec::new();
    let (Some(max), Some(req)) = (
        machine.projects.get(project),
        manifest.projects.get(project),
    ) else {
        if !machine.projects.contains_key(project) {
            issues.push(ConfigIssue::new(
                format!("projects.{project}"),
                "project is not defined in the trusted machine config; add it there to authorize it",
            ));
        }
        if !manifest.projects.contains_key(project) {
            issues.push(ConfigIssue::new(
                format!("projects.{project}"),
                "project is not defined in the workspace manifest",
            ));
        }
        return Err(ConfigError::Invalid {
            source_name: SOURCE.to_owned(),
            issues,
        });
    };
    let Some(preset) = manifest.teams.get(team) else {
        issues.push(ConfigIssue::new(
            format!("teams.{team}"),
            "team is not defined in the workspace manifest or presets",
        ));
        return Err(ConfigError::Invalid {
            source_name: SOURCE.to_owned(),
            issues,
        });
    };

    let limits = merge_limits(project, req, max, &mut issues);
    let ctx = Ctx {
        machine,
        project,
        limits: &limits,
    };

    let mut roles = BTreeMap::new();
    for (name, role) in &preset.roles {
        let path = format!("teams.{team}.roles.{name}");
        let selection = match role.routing {
            RoleRouting::Fixed => {
                let Some(profile) = role.profile.clone() else {
                    issues.push(ConfigIssue::new(
                        format!("{path}.profile"),
                        "a fixed role needs `profile`",
                    ));
                    continue;
                };
                if !ctx.check_profile(&format!("{path}.profile"), &profile, &mut issues) {
                    continue;
                }
                let default = machine
                    .bindings
                    .get(&profile)
                    .and_then(|b| b.default_route.clone());
                let Some(route) = role.route.clone().or(default) else {
                    issues.push(ConfigIssue::new(
                        format!("{path}.route"),
                        format!("profile `{profile}` has no `default_route` in the machine config; pin `route` or set one"),
                    ));
                    continue;
                };
                if ctx.check_route(&format!("{path}.route"), &route, &mut issues) {
                    if let Some(r) = machine.model_routes.get(&route) {
                        if r.profile != profile {
                            issues.push(ConfigIssue::new(
                                format!("{path}.route"),
                                format!(
                                    "route `{route}` runs under profile `{}`, not `{profile}`",
                                    r.profile
                                ),
                            ));
                        }
                    }
                }
                RouteSelection::Fixed { profile, route }
            }
            RoleRouting::Auto => {
                for r in &role.candidate_routes {
                    ctx.check_route(&format!("{path}.candidate_routes"), r, &mut issues);
                }
                RouteSelection::Auto {
                    candidates: role.candidate_routes.clone(),
                }
            }
        };
        roles.insert(
            name.clone(),
            ResolvedRole {
                kind: role.role,
                selection,
            },
        );
    }

    if let Some(routing) = &preset.routing {
        for r in &routing.allowed_routes {
            ctx.check_route(
                &format!("teams.{team}.routing.allowed_routes"),
                r,
                &mut issues,
            );
        }
    }
    let mut plan_review = preset.plan_review.clone().unwrap_or_default();
    for r in &plan_review.candidate_routes {
        ctx.check_route(
            &format!("teams.{team}.plan_review.candidate_routes"),
            r,
            &mut issues,
        );
    }
    plan_review.max_rounds = plan_review.max_rounds.min(limits.max_plan_review_rounds);
    plan_review.max_wall_seconds = plan_review
        .max_wall_seconds
        .min(limits.max_plan_review_seconds);
    if plan_review.mode != crate::domain::plan::PlanReviewMode::Off && plan_review.max_rounds == 0 {
        issues.push(ConfigIssue::new(
            format!("projects.{project}.max_plan_review_rounds"),
            format!("is 0 but team `{team}` enables plan review"),
        ));
    }

    let role_count = u32::try_from(preset.roles.len()).unwrap_or(u32::MAX);
    if role_count > limits.max_agents {
        issues.push(ConfigIssue::new(
            format!("teams.{team}.roles"),
            format!(
                "{role_count} roles exceed max_agents = {} for project `{project}`",
                limits.max_agents
            ),
        ));
    }
    if preset.security.as_ref().is_some_and(|s| s.enabled) && !limits.allow_cybersecurity {
        issues.push(ConfigIssue::new(
            format!("teams.{team}.security.enabled"),
            format!("project `{project}` does not allow cybersecurity mode (`allow_cybersecurity`) in both configs"),
        ));
    }

    finish(SOURCE, issues)?;
    let version = ContentDigest::of_canonical(&VersionInput {
        project,
        team,
        limits: &limits,
        roles: &roles,
        routing: &preset.routing,
        plan_review: &plan_review,
        security: &preset.security,
    })
    .expect("policy types always serialize");
    Ok(EffectivePolicy {
        project: project.clone(),
        team: team.clone(),
        limits,
        roles,
        routing: preset.routing.clone(),
        plan_review,
        security: preset.security.clone(),
        version,
    })
}

fn merge_limits(
    project: &ProjectId,
    req: &ProjectPolicy,
    max: &ProjectPolicy,
    issues: &mut Vec<ConfigIssue>,
) -> ProjectPolicy {
    let path = format!("projects.{project}");
    let looser = |field: &str, detail: String| {
        ConfigIssue::new(
            format!("{path}.{field}"),
            format!("{detail}; the workspace manifest may only request equal or tighter permissions than the machine policy"),
        )
    };
    for p in &req.allowed_profiles {
        if !max.allowed_profiles.contains(p) {
            issues.push(looser(
                "allowed_profiles",
                format!("requests profile `{p}`, which the machine policy does not allow"),
            ));
        }
    }
    for r in &req.allowed_routes {
        if !max.allowed_routes.contains(r) {
            issues.push(looser(
                "allowed_routes",
                format!("requests route `{r}`, which the machine policy does not allow"),
            ));
        }
    }
    for b in &req.allowed_billing_modes {
        if !max.allowed_billing_modes.contains(b) {
            issues.push(looser(
                "allowed_billing_modes",
                format!("requests billing mode `{b}`"),
            ));
        }
    }
    let numeric: [(&str, u64, u64); 7] = [
        ("max_agents", req.max_agents.into(), max.max_agents.into()),
        (
            "max_minutes",
            req.max_minutes.into(),
            max.max_minutes.into(),
        ),
        (
            "max_code_review_rounds",
            req.max_code_review_rounds.into(),
            max.max_code_review_rounds.into(),
        ),
        (
            "max_plan_review_rounds",
            req.max_plan_review_rounds.into(),
            max.max_plan_review_rounds.into(),
        ),
        (
            "max_plan_review_seconds",
            req.max_plan_review_seconds.into(),
            max.max_plan_review_seconds.into(),
        ),
        (
            "max_restarts_per_worker",
            req.max_restarts_per_worker.into(),
            max.max_restarts_per_worker.into(),
        ),
        (
            "max_estimated_api_usd_micros",
            req.max_estimated_api_usd_micros,
            max.max_estimated_api_usd_micros,
        ),
    ];
    for (field, r, m) in numeric {
        if r > m {
            issues.push(looser(
                field,
                format!("requests {r} but the machine maximum is {m}"),
            ));
        }
    }
    let flags = [
        (
            "allow_auto_model_escalation",
            req.allow_auto_model_escalation,
            max.allow_auto_model_escalation,
        ),
        ("allow_push", req.allow_push, max.allow_push),
        ("allow_deploy", req.allow_deploy, max.allow_deploy),
        (
            "allow_cybersecurity",
            req.allow_cybersecurity,
            max.allow_cybersecurity,
        ),
    ];
    for (field, r, m) in flags {
        if r && !m {
            issues.push(looser(
                field,
                "requests `true` but the machine policy has `false`".to_owned(),
            ));
        }
    }
    if !req.data_policy.is_at_most(max.data_policy) {
        issues.push(looser(
            "data_policy",
            "requests \"hybrid\" but the machine policy is \"local-only\"".to_owned(),
        ));
    }
    if req.plan_approval == PlanApproval::RiskBased && max.plan_approval == PlanApproval::Manual {
        issues.push(looser(
            "plan_approval",
            "requests \"risk-based\" but the machine policy is \"manual\"".to_owned(),
        ));
    }
    // Every requested value is now known to be within the maximum, so the
    // request is the effective policy; only the trusted repository path comes
    // from the machine.
    ProjectPolicy {
        repository: max.repository.clone(),
        ..req.clone()
    }
}

struct Ctx<'a> {
    machine: &'a MachineConfig,
    project: &'a ProjectId,
    limits: &'a ProjectPolicy,
}

impl Ctx<'_> {
    fn check_profile(
        &self,
        path: &str,
        profile: &ProfileName,
        issues: &mut Vec<ConfigIssue>,
    ) -> bool {
        if !self.limits.allowed_profiles.contains(profile) {
            issues.push(ConfigIssue::new(
                path,
                format!(
                    "profile `{profile}` is not in projects.{}.allowed_profiles",
                    self.project
                ),
            ));
            return false;
        }
        let Some(binding) = self.machine.bindings.get(profile) else {
            issues.push(ConfigIssue::new(
                path,
                format!("profile `{profile}` has no machine binding; run `rookery profiles add`"),
            ));
            return false;
        };
        if !self.limits.data_policy.permits(binding.provider) {
            issues.push(ConfigIssue::new(
                path,
                format!(
                    "profile `{profile}` uses cloud provider `{}` but the project is local-only",
                    binding.provider
                ),
            ));
            return false;
        }
        true
    }

    fn check_route(&self, path: &str, route: &RouteId, issues: &mut Vec<ConfigIssue>) -> bool {
        if !self.limits.allowed_routes.contains(route) {
            issues.push(ConfigIssue::new(
                path,
                format!(
                    "route `{route}` is not in projects.{}.allowed_routes",
                    self.project
                ),
            ));
            return false;
        }
        let Some(r) = self.machine.model_routes.get(route) else {
            issues.push(ConfigIssue::new(
                path,
                format!("route `{route}` is not defined in the machine catalog"),
            ));
            return false;
        };
        let mut ok = self.check_profile(path, &r.profile, issues);
        if !self.limits.allowed_billing_modes.contains(&r.billing_mode) {
            issues.push(ConfigIssue::new(
                path,
                format!(
                    "route `{route}` uses billing mode `{}`, which the project does not allow",
                    r.billing_mode
                ),
            ));
            ok = false;
        }
        if !r.allowed_projects.is_empty() && !r.allowed_projects.contains(self.project) {
            issues.push(ConfigIssue::new(
                path,
                format!(
                    "route `{route}` is not available to project `{}`",
                    self.project
                ),
            ));
            ok = false;
        }
        if let Some(lm) = r
            .model_ref
            .as_ref()
            .and_then(|m| self.machine.local_models.get(m))
        {
            if !lm.allowed_projects.is_empty() && !lm.allowed_projects.contains(self.project) {
                issues.push(ConfigIssue::new(
                    path,
                    format!(
                        "local model behind route `{route}` is not available to project `{}`",
                        self.project
                    ),
                ));
                ok = false;
            }
            if self.limits.data_policy == DataPolicy::LocalOnly && !lm.local_inference_only {
                issues.push(ConfigIssue::new(
                    path,
                    format!("route `{route}` uses a local model without `local_inference_only`; a local-only project requires it"),
                ));
                ok = false;
            }
        }
        ok
    }
}
