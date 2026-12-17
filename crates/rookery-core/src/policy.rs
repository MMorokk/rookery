//! Policy engine (spec 6.5, 6.10.4). Every operation that could launch work,
//! move data or spend money asks the engine first. Decisions are typed:
//! [`PolicyDecision::Allow`], [`PolicyDecision::Deny`] with a [`DenyReason`],
//! or [`PolicyDecision::RequireApproval`].
//!
//! This module implements the checks that need only configuration. Routing
//! (Task 3), planning and scope checks (Task 4) and runtime state checks add
//! their own decisions using the same types.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::config::{AccessProblem, EffectivePolicy, MachineConfig};
use crate::domain::budget::Money;
use crate::domain::provider::{BillingMode, ProviderKind};
use crate::domain::run::RunMode;
use crate::ids::{ProfileName, RouteId};

/// Stable machine-readable denial code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DenyCode {
    /// Profile not allowed for the project.
    ProfileNotAllowed,
    /// Profile has no machine binding.
    ProfileUnbound,
    /// Provider not permitted (data policy or no allowed profile).
    ProviderNotAllowed,
    /// Route not allowed or unknown.
    RouteNotAllowed,
    /// Concurrency limit reached.
    ConcurrencyLimit,
    /// Billing mode not allowed.
    BillingModeNotAllowed,
    /// Metered spend disabled (limit is zero).
    MeteredSpendDisabled,
    /// Estimated spend would exceed the limit.
    BudgetExceeded,
    /// Data would leave a local-only project.
    LocalOnlyViolation,
    /// Operation not permitted by project policy.
    OperationNotPermitted,
    /// Run mode not permitted.
    ModeNotPermitted,
    /// A required security scope is missing.
    ScopeRequired,
}

/// Why something was denied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DenyReason {
    /// Code.
    pub code: DenyCode,
    /// Human-readable, actionable explanation (no secrets).
    pub message: String,
}

impl fmt::Display for DenyReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({:?})", self.message, self.code)
    }
}

/// A policy decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum PolicyDecision {
    /// Permitted.
    Allow,
    /// Refused.
    Deny(DenyReason),
    /// Permitted only after an operator approval.
    RequireApproval {
        /// What needs approval and why.
        reason: String,
    },
}

impl PolicyDecision {
    fn deny(code: DenyCode, message: impl Into<String>) -> Self {
        Self::Deny(DenyReason {
            code,
            message: message.into(),
        })
    }

    /// True for [`PolicyDecision::Allow`].
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }

    /// Combine: any deny wins, then any approval requirement, else allow.
    pub fn and(self, other: PolicyDecision) -> PolicyDecision {
        match (self, other) {
            (d @ Self::Deny(_), _) | (_, d @ Self::Deny(_)) => d,
            (a @ Self::RequireApproval { .. }, _) | (_, a @ Self::RequireApproval { .. }) => a,
            _ => Self::Allow,
        }
    }
}

/// High-impact operations gated by project policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    /// `git push` to a remote.
    Push,
    /// Deployment.
    Deploy,
    /// Automatic route escalation to a stronger model.
    AutoEscalation,
}

/// Evaluates configuration-level policy for one authorized project/team.
#[derive(Debug, Clone, Copy)]
pub struct PolicyEngine<'a> {
    effective: &'a EffectivePolicy,
    machine: &'a MachineConfig,
}

impl<'a> PolicyEngine<'a> {
    /// Create an engine over an authorized policy and its machine config.
    pub fn new(effective: &'a EffectivePolicy, machine: &'a MachineConfig) -> Self {
        Self { effective, machine }
    }

    /// The effective policy.
    pub fn effective(&self) -> &EffectivePolicy {
        self.effective
    }

    fn from_problems(problems: Vec<AccessProblem>) -> PolicyDecision {
        match problems.into_iter().next() {
            None => PolicyDecision::Allow,
            Some(p) => PolicyDecision::deny(p.code, p.message),
        }
    }

    /// May this profile be used? Same rules as [`crate::config::authorize`]
    /// (allowed, bound, and for local-only projects a truly local model with
    /// `local_inference_only = true`).
    pub fn check_profile(&self, profile: &ProfileName) -> PolicyDecision {
        Self::from_problems(self.machine.profile_access_problems(
            &self.effective.project,
            &self.effective.limits,
            profile,
        ))
    }

    /// Coarse pre-filter: could *any* allowed profile of this provider kind be
    /// permitted? Necessary but not sufficient — a `local` provider kind says
    /// nothing about where inference actually runs. Use [`Self::check_profile`],
    /// [`Self::check_route`] or [`Self::check_data_destination`] for decisions.
    pub fn check_provider(&self, provider: ProviderKind) -> PolicyDecision {
        let limits = &self.effective.limits;
        if !limits.data_policy.permits(provider) {
            return PolicyDecision::deny(
                DenyCode::LocalOnlyViolation,
                format!(
                    "project `{}` is local-only; provider `{provider}` is a cloud destination",
                    self.effective.project
                ),
            );
        }
        let allowed = limits
            .allowed_profiles
            .iter()
            .filter_map(|p| self.machine.bindings.get(p))
            .any(|b| b.provider == provider);
        if allowed {
            PolicyDecision::Allow
        } else {
            PolicyDecision::deny(
                DenyCode::ProviderNotAllowed,
                format!(
                    "no allowed profile of project `{}` uses provider `{provider}`",
                    self.effective.project
                ),
            )
        }
    }

    /// May this route be used? Same rules as [`crate::config::authorize`]:
    /// allowed and defined, profile permitted, billing mode allowed, route and
    /// local-model project allowlists, and for local-only projects inference
    /// that provably stays local.
    pub fn check_route(&self, route: &RouteId) -> PolicyDecision {
        Self::from_problems(self.machine.route_access_problems(
            &self.effective.project,
            &self.effective.limits,
            route,
        ))
    }

    /// Is this billing mode allowed?
    pub fn check_billing_mode(&self, mode: BillingMode) -> PolicyDecision {
        if self.effective.limits.allowed_billing_modes.contains(&mode) {
            PolicyDecision::Allow
        } else {
            PolicyDecision::deny(
                DenyCode::BillingModeNotAllowed,
                format!(
                    "billing mode `{mode}` is not allowed for project `{}`",
                    self.effective.project
                ),
            )
        }
    }

    /// May one more worker start, given `active` workers already holding slots?
    pub fn check_spawn(&self, active: u32) -> PolicyDecision {
        let max = self.effective.limits.max_agents;
        if active < max {
            PolicyDecision::Allow
        } else {
            PolicyDecision::deny(
                DenyCode::ConcurrencyLimit,
                format!("{active} of max_agents = {max} worker slots are in use"),
            )
        }
    }

    /// May a task spend under `mode` with `estimate`, given `reserved_usd_micros`
    /// already reserved for the run? Metered spend defaults to zero (disabled).
    pub fn check_spend(
        &self,
        mode: BillingMode,
        estimate: Option<&Money>,
        reserved_usd_micros: u64,
    ) -> PolicyDecision {
        let billing = self.check_billing_mode(mode);
        if !billing.is_allowed() || mode != BillingMode::Api {
            return billing;
        }
        let limit = self.effective.limits.max_estimated_api_usd_micros;
        if limit == 0 {
            return PolicyDecision::deny(
                DenyCode::MeteredSpendDisabled,
                "metered API spend is disabled (max_estimated_api_usd_micros = 0)",
            );
        }
        match estimate {
            None => PolicyDecision::RequireApproval {
                reason: "the cost of this metered call is unknown; approve the spending mode explicitly".to_owned(),
            },
            Some(m) if m.currency.as_str() != "USD" => PolicyDecision::RequireApproval {
                reason: format!("estimate is in {}; the limit is in USD", m.currency),
            },
            Some(m) if reserved_usd_micros.saturating_add(m.micros) > limit => PolicyDecision::deny(
                DenyCode::BudgetExceeded,
                format!(
                    "estimated spend {} + reserved {reserved_usd_micros} exceeds the limit of {limit} USD micros",
                    m.micros
                ),
            ),
            Some(_) => PolicyDecision::Allow,
        }
    }

    /// May a message/artifact be sent to a worker running `recipient_route`
    /// (its inference destination)? Identical to [`Self::check_route`]: in a
    /// local-only project the route must provably keep inference local.
    pub fn check_data_destination(&self, recipient_route: &RouteId) -> PolicyDecision {
        self.check_route(recipient_route)
    }

    /// May a high-impact operation proceed? Even when allowed, push/deploy
    /// need a per-operation approval.
    pub fn check_operation(&self, op: Operation) -> PolicyDecision {
        let l = &self.effective.limits;
        let (allowed, name) = match op {
            Operation::Push => (l.allow_push, "push"),
            Operation::Deploy => (l.allow_deploy, "deploy"),
            Operation::AutoEscalation => {
                return if l.allow_auto_model_escalation {
                    PolicyDecision::Allow
                } else {
                    PolicyDecision::RequireApproval {
                        reason: "automatic model escalation is not pre-authorized for this project"
                            .to_owned(),
                    }
                };
            }
        };
        if allowed {
            PolicyDecision::RequireApproval {
                reason: format!("{name} is a high-impact operation"),
            }
        } else {
            PolicyDecision::deny(
                DenyCode::OperationNotPermitted,
                format!(
                    "{name} is disabled for project `{}` (allow_{name} = false)",
                    self.effective.project
                ),
            )
        }
    }

    /// May a run start in `mode`? Cybersecurity needs project permission and a scope.
    pub fn check_run_mode(&self, mode: RunMode, has_approved_scope: bool) -> PolicyDecision {
        match mode {
            RunMode::Standard => PolicyDecision::Allow,
            RunMode::Cybersecurity if !self.effective.limits.allow_cybersecurity => {
                PolicyDecision::deny(
                    DenyCode::ModeNotPermitted,
                    format!(
                        "project `{}` does not allow cybersecurity mode",
                        self.effective.project
                    ),
                )
            }
            RunMode::Cybersecurity if !has_approved_scope => PolicyDecision::deny(
                DenyCode::ScopeRequired,
                "cybersecurity mode requires an approved, unexpired scope revision (--scope)",
            ),
            RunMode::Cybersecurity => PolicyDecision::Allow,
        }
    }
}
