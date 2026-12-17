//! Account/model profile registry records (spec 5, 6.5).
//!
//! A profile stores only non-secret metadata and an opaque [`AccountRef`];
//! authentication happens inside the assigned runtime.

use serde::{Deserialize, Serialize};

use crate::domain::provider::{BillingMode, HarnessKind, ProviderKind};
use crate::ids::{AccountRef, LocalModelRef, ProfileName, RouteId, RuntimeLabel};
use crate::timestamp::Timestamp;

/// Verification state of a profile or model route. A boolean config flag is
/// never proof: only a probe/attestation produces [`VerificationStatus::Verified`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum VerificationStatus {
    /// Never verified on this machine.
    Unverified,
    /// Verified by a probe or capability test.
    Verified {
        /// When verification succeeded.
        at: Timestamp,
        /// Sanitized evidence (versions, test IDs); never credentials.
        evidence: String,
    },
    /// Verification was attempted and failed.
    Failed {
        /// When it failed.
        at: Timestamp,
        /// Sanitized reason.
        reason: String,
    },
    /// Was verified but must be re-checked (upgrade, expiry, reauth).
    Stale {
        /// When it became stale.
        since: Timestamp,
    },
}

impl VerificationStatus {
    /// True only for [`VerificationStatus::Verified`].
    pub fn is_verified(&self) -> bool {
        matches!(self, Self::Verified { .. })
    }
}

/// Identity actually observed from the provider (spec 6.8 step 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedIdentity {
    /// Non-secret account label (e.g. e-mail or org name) as reported.
    pub account_label: Option<String>,
    /// Model identifier as reported by the provider.
    pub model: Option<String>,
    /// Billing mode as reported, if the provider exposes it.
    pub billing_mode: Option<BillingMode>,
    /// When it was observed.
    pub observed_at: Timestamp,
}

/// A registered profile: logical name bound to a provider identity on this machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    /// Logical alias shared with portable manifests.
    pub name: ProfileName,
    /// Inference/identity provider.
    pub provider: ProviderKind,
    /// Native harness that drives it.
    pub harness: HarnessKind,
    /// Runtime label from the machine registry.
    pub runtime: RuntimeLabel,
    /// Opaque credential reference (cloud providers).
    pub account_ref: Option<AccountRef>,
    /// Local model profile (local provider).
    pub local_model: Option<LocalModelRef>,
    /// Default verified route for fixed-profile roles.
    pub default_route: Option<RouteId>,
    /// Verification state.
    pub verification: VerificationStatus,
    /// Last observed identity, if any.
    pub observed_identity: Option<ObservedIdentity>,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update time.
    pub updated_at: Timestamp,
}
