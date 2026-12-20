//! Model route catalog entries (spec 6.10.1).
//!
//! A route is an approved tuple of model, profile (account), harness, backend
//! and runtime. Unknown costs stay `None`; they are never guessed.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::domain::budget::Currency;
use crate::domain::profile::VerificationStatus;
use crate::domain::provider::{
    BillingMode, HarnessKind, ModelCapability, ProviderKind, QualityTier,
};
use crate::ids::{LocalModelRef, ProfileName, ProjectId, RouteId};
use crate::timestamp::Timestamp;

/// Which model a route runs.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ModelSelector {
    /// Provider-native model ID (cloud).
    Provider {
        /// Exact provider model identifier.
        model_id: String,
    },
    /// Local model profile from machine config (`[local_models.*]`).
    Local {
        /// Local model key.
        model_ref: LocalModelRef,
    },
}

/// Verified API price with provenance (spec 6.10.1). Integer micro-units.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiPrice {
    /// ISO 4217 currency.
    pub currency: Currency,
    /// Price per million input tokens, in micro-units of `currency`.
    pub input_micros_per_mtok: u64,
    /// Price per million output tokens, in micro-units of `currency`.
    pub output_micros_per_mtok: u64,
    /// Date the price was verified (ISO 8601 date, e.g. `2026-12-01`).
    pub as_of: String,
    /// Where the price came from (URL or note).
    pub provenance: String,
}

/// Subscription quota as reported by the provider (if it reports one).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaStatus {
    /// Remaining units, if reported.
    pub remaining: Option<u64>,
    /// Unit label as reported (e.g. `messages`, `requests`).
    pub unit: String,
    /// When the quota resets, if reported.
    pub resets_at: Option<Timestamp>,
    /// When this status was observed.
    pub reported_at: Timestamp,
}

/// Local compute cost estimate.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalComputeCost {
    /// Estimated seconds of inference per turn, if measured.
    pub est_seconds_per_turn: Option<u32>,
    /// Estimated power draw in watts, if measured.
    pub est_watts: Option<u32>,
}

/// Cost information for a route. Every field is optional: unknown stays unknown.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CostInfo {
    /// Verified metered price (billing mode `api`).
    pub api_price: Option<ApiPrice>,
    /// Latest observed quota (billing mode `subscription`).
    pub quota: Option<QuotaStatus>,
    /// Local compute estimate (billing mode `local`).
    pub local_compute: Option<LocalComputeCost>,
    /// User-defined relative cost weight (policy weighting, not dollars).
    pub relative_cost: Option<u32>,
}

/// Measured route quality from calibration/benchmarks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeasuredQuality {
    /// Completed-task success rate in permille (0..=1000).
    pub success_permille: u16,
    /// Tool-call reliability in permille (0..=1000).
    pub tool_reliability_permille: u16,
    /// Number of samples behind the measurement.
    pub samples: u32,
    /// When last validated.
    pub last_validated: Timestamp,
}

/// A trusted catalog entry as seen by the router.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteEntry {
    /// Route ID.
    pub id: RouteId,
    /// Profile (account binding) the route runs under.
    pub profile: ProfileName,
    /// Provider of that profile.
    pub provider: ProviderKind,
    /// Harness of that profile.
    pub harness: HarnessKind,
    /// Model.
    pub model: ModelSelector,
    /// Configured default quality tier.
    pub tier: QualityTier,
    /// Per-task-family tier overrides (family name → tier).
    pub task_family_tiers: BTreeMap<String, QualityTier>,
    /// Billing mode.
    pub billing_mode: BillingMode,
    /// Capabilities (verified or operator-declared; see `verification`).
    pub capabilities: BTreeSet<ModelCapability>,
    /// Verified context limit in tokens.
    pub context_limit: Option<u32>,
    /// Cost information with provenance.
    pub cost: CostInfo,
    /// Measured quality, if calibrated.
    pub measured: Option<MeasuredQuality>,
    /// Verification state of the route on this machine.
    pub verification: VerificationStatus,
    /// Projects allowed to use it (empty: any project whose policy allows it).
    pub allowed_projects: Vec<ProjectId>,
    /// True only for a local profile whose local model has
    /// `local_inference_only = true` (private endpoint enforced by validation).
    /// Equals [`crate::config::MachineConfig::route_is_local`].
    pub local_inference_only: bool,
}

impl RouteEntry {
    /// True if the route's inference provably stays local. A `local`
    /// provider kind alone is not enough (the endpoint might be remote).
    pub fn is_local(&self) -> bool {
        !self.provider.is_cloud() && self.local_inference_only
    }

    /// Effective tier for a task family (override or default).
    pub fn tier_for(&self, family: Option<&str>) -> QualityTier {
        family
            .and_then(|f| self.task_family_tiers.get(f).copied())
            .unwrap_or(self.tier)
    }
}

/// One candidate considered by the router, with its outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateEvaluation {
    /// Route.
    pub route: RouteId,
    /// Effective tier for the task.
    pub tier: QualityTier,
    /// Whether it passed every filter and the quality floor.
    pub eligible: bool,
    /// Why it was rejected (if not eligible or not chosen).
    pub rejected_reason: Option<String>,
    /// Estimated spend, if comparable.
    pub estimated_cost: Option<crate::domain::budget::Money>,
    /// Relative cost weight, if configured.
    pub relative_cost: Option<u32>,
    /// Typed rejection code; absent for eligible candidates and in decisions
    /// recorded before codes existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<crate::routing::RejectCode>,
}

/// A persisted routing decision (`rookery routing explain`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteDecision {
    /// Run.
    pub run_id: crate::ids::RunId,
    /// Task.
    pub task_id: crate::ids::TaskId,
    /// Applied policy version (effective policy digest).
    pub policy_version: crate::digest::ContentDigest,
    /// Selected route; `None` if blocked/queued.
    pub selected: Option<RouteId>,
    /// Explanation.
    pub reason: String,
    /// All candidates with outcomes.
    pub candidates: Vec<CandidateEvaluation>,
    /// Route this decision escalated from, if an escalation.
    pub escalated_from: Option<RouteId>,
    /// Whether the selection was a user pin.
    pub pinned: bool,
    /// When.
    pub decided_at: Timestamp,
}
