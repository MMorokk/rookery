//! Approvals bound to exact content digests (spec 6.11.1, 6.12.2).

use serde::{Deserialize, Serialize};

use crate::digest::ContentDigest;
use crate::domain::provider::Actor;
use crate::ids::{
    ApprovalId, PlanId, ProviderRequestId, RevisionNumber, RunId, ScopeId, TaskId, WorkerId,
};
use crate::timestamp::Timestamp;

/// What is being approved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ApprovalSubject {
    /// A plan revision (bound to its digest).
    PlanRevision {
        /// Plan.
        plan_id: PlanId,
        /// Revision.
        revision: RevisionNumber,
        /// Digest approved.
        digest: ContentDigest,
    },
    /// A security scope revision (bound to its digest).
    ScopeRevision {
        /// Scope.
        scope_id: ScopeId,
        /// Revision.
        revision: RevisionNumber,
        /// Digest approved.
        digest: ContentDigest,
    },
    /// A provider tool/permission request from a worker.
    ProviderRequest {
        /// Worker.
        worker_id: WorkerId,
        /// Provider request ID.
        request_id: ProviderRequestId,
        /// Sanitized description of the action.
        action: String,
    },
    /// A high-impact operation (push, deploy, metered spend, route escalation).
    Operation {
        /// Task, if any.
        task_id: Option<TaskId>,
        /// Operation code, e.g. `push`, `deploy`, `metered_spend`, `escalation`.
        operation: String,
        /// Human-readable detail.
        detail: String,
    },
}

impl ApprovalSubject {
    /// The digest this approval is bound to, if any.
    pub fn digest(&self) -> Option<&ContentDigest> {
        match self {
            Self::PlanRevision { digest, .. } | Self::ScopeRevision { digest, .. } => Some(digest),
            _ => None,
        }
    }
}

/// Approval lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalState {
    /// Awaiting a decision.
    Pending,
    /// Granted.
    Granted,
    /// Denied.
    Denied,
    /// Revoked after being granted.
    Revoked,
    /// Invalidated because the approved content changed.
    Stale,
}

/// An approval request/decision. Only the operator (or daemon under trusted
/// auto-approval policy) can resolve; never a worker or message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approval {
    /// ID.
    pub id: ApprovalId,
    /// Run, if run-scoped.
    pub run_id: Option<RunId>,
    /// Subject.
    pub subject: ApprovalSubject,
    /// State.
    pub state: ApprovalState,
    /// Requested at.
    pub requested_at: Timestamp,
    /// Resolved by.
    pub resolved_by: Option<Actor>,
    /// Resolved at.
    pub resolved_at: Option<Timestamp>,
    /// Reason for denial/revocation.
    pub reason: Option<String>,
}

impl Approval {
    /// True iff granted *and* bound to exactly `current` (stale approvals never pass).
    pub fn authorizes(&self, current: &ContentDigest) -> bool {
        self.state == ApprovalState::Granted && self.subject.digest() == Some(current)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approval(digest: ContentDigest, state: ApprovalState) -> Approval {
        Approval {
            id: ApprovalId::new(),
            run_id: None,
            subject: ApprovalSubject::PlanRevision {
                plan_id: PlanId::new(),
                revision: RevisionNumber::FIRST,
                digest,
            },
            state,
            requested_at: Timestamp::from_unix_millis(0).unwrap(),
            resolved_by: Some(Actor::Operator),
            resolved_at: None,
            reason: None,
        }
    }

    #[test]
    fn approval_is_bound_to_digest() {
        let d1 = ContentDigest::of_bytes(b"rev1");
        let d2 = ContentDigest::of_bytes(b"rev2");
        let a = approval(d1.clone(), ApprovalState::Granted);
        assert!(a.authorizes(&d1));
        assert!(
            !a.authorizes(&d2),
            "changed content must invalidate the approval"
        );
        assert!(!approval(d1.clone(), ApprovalState::Pending).authorizes(&d1));
        assert!(!approval(d1.clone(), ApprovalState::Stale).authorizes(&d1));
    }
}
