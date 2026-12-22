//! Plans, immutable plan revisions and the plan state machine (spec 6.11).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::digest::ContentDigest;
use crate::domain::provider::{Actor, ComplexityBand, ModelCapability, RiskLevel};
use crate::domain::security::ScopeRef;
use crate::domain::state::StateMachine;
use crate::ids::{CommitSha, PlanId, ProjectId, RevisionNumber, TaskKey, TeamName};
use crate::timestamp::Timestamp;

/// Plan-review mode (spec 6.11.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlanReviewMode {
    /// No independent reviewer.
    #[default]
    Off,
    /// Review every substantive plan.
    On,
    /// Review complex/critical/ambiguous plans only.
    Auto,
}

/// Plan lifecycle (spec 6.11.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanState {
    /// Being drafted by the lead.
    Draft,
    /// Review requested; reviewer not yet running.
    ReviewPending,
    /// Reviewer running.
    Reviewing,
    /// Blocked on user clarification.
    WaitingClarification,
    /// Lead produced a new revision.
    Revised,
    /// Gates satisfied; awaiting approval.
    Ready,
    /// Current revision approved (digest-bound).
    Approved,
    /// Tasks executing.
    Executing,
    /// All tasks finished.
    Completed,
    /// Replaced by another plan.
    Superseded,
    /// Canceled.
    Canceled,
}

impl StateMachine for PlanState {
    const ENTITY: &'static str = "plan";

    fn can_transition_to(&self, next: &Self) -> bool {
        use PlanState::*;
        if self.is_terminal() {
            return false;
        }
        match (self, next) {
            (_, Canceled | Superseded) => true,
            (Draft, ReviewPending | WaitingClarification | Revised | Ready) => true,
            // ReviewPending → Ready: review skipped by `auto` or explicitly waived.
            (ReviewPending, Reviewing | Ready) => true,
            (Reviewing, WaitingClarification | Revised | Ready | ReviewPending) => true,
            (WaitingClarification, Revised | Ready | ReviewPending) => true,
            (Revised, ReviewPending | WaitingClarification | Ready) => true,
            // Ready → Revised: substantive change invalidates readiness.
            (Ready, Approved | Revised | ReviewPending) => true,
            // Approved → Revised: baseline/scope/plan change invalidates the approval.
            (Approved, Executing | Revised) => true,
            // Executing → Revised: replanning at a checkpoint needs re-approval.
            (Executing, Completed | Revised) => true,
            _ => false,
        }
    }

    fn is_terminal(&self) -> bool {
        matches!(
            self,
            PlanState::Completed | PlanState::Superseded | PlanState::Canceled
        )
    }
}

impl PlanState {
    /// Whether writers may run in this state.
    pub fn permits_writers(&self) -> bool {
        matches!(self, PlanState::Approved | PlanState::Executing)
    }

    /// Being planned and not approved yet: drafted, under review, waiting
    /// for a clarification, revised or ready for approval.
    pub fn awaits_approval(&self) -> bool {
        matches!(
            self,
            PlanState::Draft
                | PlanState::ReviewPending
                | PlanState::Reviewing
                | PlanState::WaitingClarification
                | PlanState::Revised
                | PlanState::Ready
        )
    }
}

/// One task inside a plan's DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanTask {
    /// Plan-local key.
    pub key: TaskKey,
    /// Title.
    pub title: String,
    /// Description.
    pub description: String,
    /// Expected deliverables.
    #[serde(default)]
    pub deliverables: Vec<String>,
    /// Acceptance checks.
    #[serde(default)]
    pub acceptance_checks: Vec<String>,
    /// Dependencies (plan-local keys).
    #[serde(default)]
    pub depends_on: Vec<TaskKey>,
    /// Complexity band.
    pub complexity: ComplexityBand,
    /// Risk.
    pub risk: RiskLevel,
    /// Task family for routing.
    #[serde(default)]
    pub family: Option<String>,
    /// Capabilities required of the route.
    #[serde(default)]
    pub required_capabilities: BTreeSet<ModelCapability>,
    /// Project/file boundaries the task may touch.
    #[serde(default)]
    pub file_boundaries: Vec<String>,
}

/// Plan content authored by the lead (untrusted model output; validated).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanContent {
    /// Summary of the approach.
    pub summary: String,
    /// Task DAG.
    pub tasks: Vec<PlanTask>,
    /// Assumptions.
    #[serde(default)]
    pub assumptions: Vec<String>,
    /// Risks.
    #[serde(default)]
    pub risks: Vec<String>,
    /// Alternatives considered.
    #[serde(default)]
    pub alternatives: Vec<String>,
    /// Required reviews.
    #[serde(default)]
    pub required_reviews: Vec<String>,
    /// Verification approach.
    #[serde(default)]
    pub verification: Vec<String>,
    /// Rollback approach.
    #[serde(default)]
    pub rollback: Vec<String>,
    /// Estimated workload (free text).
    #[serde(default)]
    pub estimated_workload: Option<String>,
}

/// Inputs a plan revision is based on; part of the digest (spec 6.11.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanBasis {
    /// Original goal text.
    pub goal: String,
    /// User constraints.
    pub constraints: Vec<String>,
    /// Project base commit.
    pub base_commit: Option<CommitSha>,
    /// Digest of the effective policy ([`crate::config::EffectivePolicy::version`]).
    pub policy_version: ContentDigest,
    /// Reviewer mode in force.
    pub review_mode: PlanReviewMode,
    /// Security scope revision, if cybersecurity mode.
    pub scope: Option<ScopeRef>,
}

/// An immutable plan revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanRevision {
    /// Plan.
    pub plan_id: PlanId,
    /// Revision number.
    pub revision: RevisionNumber,
    /// Basis inputs.
    pub basis: PlanBasis,
    /// Content.
    pub content: PlanContent,
    /// Digest of `(plan_id, revision, basis, content)`.
    pub digest: ContentDigest,
    /// Digest schema the digest was computed with (absent in old records = 1).
    #[serde(default = "plan_digest_schema_v1")]
    pub digest_schema: u32,
    /// Author (assigned lead or operator).
    pub author: Actor,
    /// Creation time.
    pub created_at: Timestamp,
}

/// Digest schema version; bump if the digested structure changes.
pub const PLAN_DIGEST_SCHEMA: u32 = 1;

fn plan_digest_schema_v1() -> u32 {
    1
}

#[derive(Serialize)]
struct DigestInput<'a> {
    schema: u32,
    plan_id: &'a PlanId,
    revision: RevisionNumber,
    basis: &'a PlanBasis,
    content: &'a PlanContent,
}

impl PlanRevision {
    /// Compute the digest identifying a revision.
    pub fn compute_digest(
        plan_id: &PlanId,
        revision: RevisionNumber,
        basis: &PlanBasis,
        content: &PlanContent,
    ) -> ContentDigest {
        ContentDigest::of_canonical(&DigestInput {
            schema: PLAN_DIGEST_SCHEMA,
            plan_id,
            revision,
            basis,
            content,
        })
        .expect("plan types always serialize")
    }

    /// Build a revision, computing its digest.
    pub fn new(
        plan_id: PlanId,
        revision: RevisionNumber,
        basis: PlanBasis,
        content: PlanContent,
        author: Actor,
        created_at: Timestamp,
    ) -> Self {
        let digest = Self::compute_digest(&plan_id, revision, &basis, &content);
        Self {
            plan_id,
            revision,
            basis,
            content,
            digest,
            digest_schema: PLAN_DIGEST_SCHEMA,
            author,
            created_at,
        }
    }

    /// Recompute and compare the stored digest (tamper/corruption check).
    /// A revision recorded under an unknown digest schema never verifies.
    pub fn verify_digest(&self) -> bool {
        if self.digest_schema != PLAN_DIGEST_SCHEMA {
            return false;
        }
        Self::compute_digest(&self.plan_id, self.revision, &self.basis, &self.content)
            == self.digest
    }
}

/// A plan (header; revisions are stored separately).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    /// ID.
    pub id: PlanId,
    /// Project.
    pub project: ProjectId,
    /// Team.
    pub team: TeamName,
    /// State.
    pub state: PlanState,
    /// Latest revision number (0 before the first draft is stored).
    pub current_revision: RevisionNumber,
    /// Review rounds used so far in the current series.
    pub review_rounds: u32,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update.
    pub updated_at: Timestamp,
}
