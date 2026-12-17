//! Single source of truth for "may this project use this profile/route?".
//!
//! Both [`super::authorize`] (static team authorization) and
//! [`crate::policy::PolicyEngine`] (every runtime decision) call these
//! functions, so the two can never disagree (review finding #1).

use super::{MachineConfig, ProjectPolicy};
use crate::domain::provider::DataPolicy;
use crate::ids::{ProfileName, ProjectId, RouteId};
use crate::policy::DenyCode;

/// One reason a profile or route is not permitted for a project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessProblem {
    /// Denial code.
    pub code: DenyCode,
    /// Actionable message.
    pub message: String,
}

fn problem(code: DenyCode, message: String) -> AccessProblem {
    AccessProblem { code, message }
}

impl MachineConfig {
    /// True only if the profile is bound to the `local` provider *and* its
    /// local model is defined with `local_inference_only = true` (whose
    /// endpoint validation guarantees a loopback/private host).
    pub fn profile_is_local(&self, profile: &ProfileName) -> bool {
        self.bindings.get(profile).is_some_and(|b| {
            !b.provider.is_cloud()
                && b.model_ref
                    .as_ref()
                    .and_then(|m| self.local_models.get(m))
                    .is_some_and(|lm| lm.local_inference_only)
        })
    }

    /// True only if the route's profile is local ([`Self::profile_is_local`])
    /// *and* the route's own local model keeps inference local
    /// (`local_inference_only = true`). Identical to what
    /// `route_access_problems` requires for local-only projects.
    pub fn route_is_local(&self, route: &RouteId) -> bool {
        self.model_routes.get(route).is_some_and(|r| {
            self.profile_is_local(&r.profile)
                && r.model_ref
                    .as_ref()
                    .and_then(|m| self.local_models.get(m))
                    .is_some_and(|lm| lm.local_inference_only)
        })
    }

    /// Every reason `profile` may not be used by `project` under `limits`
    /// (empty = permitted).
    pub fn profile_access_problems(
        &self,
        project: &ProjectId,
        limits: &ProjectPolicy,
        profile: &ProfileName,
    ) -> Vec<AccessProblem> {
        if !limits.allowed_profiles.contains(profile) {
            return vec![problem(
                DenyCode::ProfileNotAllowed,
                format!("profile `{profile}` is not in projects.{project}.allowed_profiles"),
            )];
        }
        let Some(binding) = self.bindings.get(profile) else {
            return vec![problem(
                DenyCode::ProfileUnbound,
                format!("profile `{profile}` has no machine binding; run `rookery profiles add`"),
            )];
        };
        if limits.data_policy == DataPolicy::LocalOnly && !self.profile_is_local(profile) {
            let message = if binding.provider.is_cloud() {
                format!(
                    "profile `{profile}` uses cloud provider `{}` but the project is local-only",
                    binding.provider
                )
            } else {
                format!(
                    "profile `{profile}` uses a local model without `local_inference_only = true`; \
                     a local-only project requires it"
                )
            };
            return vec![problem(DenyCode::LocalOnlyViolation, message)];
        }
        Vec::new()
    }

    /// Every reason `route` may not be used by `project` under `limits`
    /// (empty = permitted).
    pub fn route_access_problems(
        &self,
        project: &ProjectId,
        limits: &ProjectPolicy,
        route: &RouteId,
    ) -> Vec<AccessProblem> {
        if !limits.allowed_routes.contains(route) {
            return vec![problem(
                DenyCode::RouteNotAllowed,
                format!("route `{route}` is not in projects.{project}.allowed_routes"),
            )];
        }
        let Some(r) = self.model_routes.get(route) else {
            return vec![problem(
                DenyCode::RouteNotAllowed,
                format!("route `{route}` is not defined in the machine catalog"),
            )];
        };
        let mut out = self.profile_access_problems(project, limits, &r.profile);
        if !limits.allowed_billing_modes.contains(&r.billing_mode) {
            out.push(problem(
                DenyCode::BillingModeNotAllowed,
                format!(
                    "route `{route}` uses billing mode `{}`, which the project does not allow",
                    r.billing_mode
                ),
            ));
        }
        if !r.allowed_projects.is_empty() && !r.allowed_projects.contains(project) {
            out.push(problem(
                DenyCode::RouteNotAllowed,
                format!("route `{route}` is not available to project `{project}`"),
            ));
        }
        if let Some(lm) = r.model_ref.as_ref().and_then(|m| self.local_models.get(m)) {
            if !lm.allowed_projects.is_empty() && !lm.allowed_projects.contains(project) {
                out.push(problem(
                    DenyCode::RouteNotAllowed,
                    format!(
                        "local model behind route `{route}` is not available to project `{project}`"
                    ),
                ));
            }
        }
        if limits.data_policy == DataPolicy::LocalOnly
            && !self.route_is_local(route)
            && !out.iter().any(|p| p.code == DenyCode::LocalOnlyViolation)
        {
            out.push(problem(
                DenyCode::LocalOnlyViolation,
                format!(
                    "route `{route}` does not keep inference local (needs a local profile and a local model \
                     with `local_inference_only = true`); the project is local-only"
                ),
            ));
        }
        out
    }
}
