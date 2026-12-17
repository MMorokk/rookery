//! Security scopes: user-owned, revisioned authorization records (spec 6.12.2).

use serde::{Deserialize, Serialize};

use crate::digest::ContentDigest;
use crate::domain::provider::DataPolicy;
use crate::ids::{ProjectId, RevisionNumber, ScopeId};
use crate::timestamp::Timestamp;

/// Reference to an exact scope revision.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ScopeRef {
    /// Scope.
    pub scope_id: ScopeId,
    /// Revision.
    pub revision: RevisionNumber,
}

/// Scope lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeState {
    /// Created; not approved.
    Draft,
    /// Approved by the operator (revision-bound).
    Approved,
    /// Revoked.
    Revoked,
}

/// Scope document body as authored by the operator (`security-scope.toml`).
/// Defaults are deny-by-default: read-only review, no target network.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeDocument {
    /// Project.
    pub project: ProjectId,
    /// Exact permitted repositories (paths or remote URLs).
    pub repositories: Vec<String>,
    /// Approved test environments.
    #[serde(default)]
    pub test_environments: Vec<String>,
    /// Operator's statement of ownership/authorization.
    pub authorization: String,
    /// Permitted operations (e.g. `read`, `edit-owned-code`, `run-tests`).
    #[serde(default = "default_operations")]
    pub permitted_operations: Vec<String>,
    /// Prohibited targets.
    #[serde(default)]
    pub prohibited_targets: Vec<String>,
    /// Prohibited operations.
    #[serde(default)]
    pub prohibited_operations: Vec<String>,
    /// Data classification label.
    pub data_classification: String,
    /// Allowed inference destinations.
    pub data_policy: DataPolicy,
    /// Network allowlist for dynamic tests (empty = no target network).
    #[serde(default)]
    pub network_allowlist: Vec<String>,
    /// Time limit per run, minutes.
    #[serde(default)]
    pub max_minutes: Option<u32>,
    /// Expiry (RFC 3339).
    pub expires_at: Timestamp,
}

fn default_operations() -> Vec<String> {
    vec!["read".to_owned()]
}

/// Scope digest schema version; bump if the digested structure changes.
pub const SCOPE_DIGEST_SCHEMA: u32 = 1;

fn scope_digest_schema_v1() -> u32 {
    1
}

/// A stored scope revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityScope {
    /// Scope.
    pub id: ScopeId,
    /// Revision.
    pub revision: RevisionNumber,
    /// Body.
    pub document: ScopeDocument,
    /// Digest of the body (approvals bind to it).
    pub digest: ContentDigest,
    /// Digest schema the digest was computed with (absent in old records = 1).
    #[serde(default = "scope_digest_schema_v1")]
    pub digest_schema: u32,
    /// State.
    pub state: ScopeState,
    /// Creation time.
    pub created_at: Timestamp,
}

impl SecurityScope {
    /// Digest of a scope document.
    pub fn digest_of(document: &ScopeDocument) -> ContentDigest {
        ContentDigest::of_canonical(document).expect("scope documents always serialize")
    }

    /// Recompute and compare the stored digest. A scope recorded under an
    /// unknown digest schema never verifies.
    pub fn verify_digest(&self) -> bool {
        self.digest_schema == SCOPE_DIGEST_SCHEMA && Self::digest_of(&self.document) == self.digest
    }

    /// Whether this revision currently authorizes work (approved and unexpired).
    pub fn is_active_at(&self, now: Timestamp) -> bool {
        self.state == ScopeState::Approved && now < self.document.expires_at
    }
}
