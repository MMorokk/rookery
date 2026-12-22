//! Tasks and the per-task state machine (spec 6.7, 10.6).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::domain::criteria::Criterion;
use crate::domain::provider::{ComplexityBand, ModelCapability, RiskLevel};
use crate::domain::state::StateMachine;
use crate::ids::{RouteId, RunId, TaskId, TaskKey, WorkerId};
use crate::timestamp::Timestamp;

/// Why a task is waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    /// Waiting for a peer's answer (must not hold an inference slot).
    Peer,
    /// Waiting for a local inference slot.
    LocalCompute,
    /// Waiting for budget to be reserved or approved.
    Budget,
    /// The account/route quota is exhausted; paused, never auto-rotated.
    Quota,
    /// Waiting for a user clarification answer.
    Clarification,
    /// Waiting for an approval decision.
    Approval,
}

/// Task lifecycle (spec 6.7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "state", content = "reason", rename_all = "snake_case")]
pub enum TaskState {
    /// Ready to be scheduled once dependencies complete.
    Queued,
    /// Slot and route reserved, worker chosen, not yet running.
    Assigned,
    /// Worker is executing it.
    Running,
    /// Blocked on something external.
    Waiting(WaitReason),
    /// Result submitted; awaiting independent code review.
    PendingReview,
    /// Done and accepted.
    Complete,
    /// Failed permanently (bounded retries exhausted or unrecoverable).
    Failed,
    /// Canceled by the operator or a run stop.
    Canceled,
}

impl StateMachine for TaskState {
    const ENTITY: &'static str = "task";

    fn can_transition_to(&self, next: &Self) -> bool {
        use TaskState::*;
        if self.is_terminal() {
            return false;
        }
        match (self, next) {
            // Cancellation and failure are reachable from every live state.
            (_, Canceled | Failed) => true,
            (Queued, Assigned | Waiting(_)) => true,
            // Assigned → Queued: reservation released / lease recovery.
            (Assigned, Running | Queued | Waiting(_)) => true,
            // Running → Queued: bounded retry or escalation at a checkpoint.
            (Running, Waiting(_) | PendingReview | Complete | Queued) => true,
            (Waiting(a), Waiting(b)) => a != b,
            (Waiting(_), Queued | Assigned | Running) => true,
            // PendingReview → Running: changes requested by the reviewer.
            (PendingReview, Complete | Running | Queued) => true,
            _ => false,
        }
    }

    fn is_terminal(&self) -> bool {
        matches!(
            self,
            TaskState::Complete | TaskState::Failed | TaskState::Canceled
        )
    }
}

/// A schedulable unit of work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    /// ID.
    pub id: TaskId,
    /// Owning run.
    pub run_id: RunId,
    /// Key of the plan task it was created from, if any.
    pub plan_task: Option<TaskKey>,
    /// Short title.
    pub title: String,
    /// Full description / instructions (untrusted model-produced text).
    pub description: String,
    /// Acceptance criteria.
    pub acceptance: Vec<String>,
    /// Complexity band.
    pub complexity: ComplexityBand,
    /// Risk level.
    pub risk: RiskLevel,
    /// Task family for per-family route quality (e.g. `docs`, `tests`).
    pub family: Option<String>,
    /// Capabilities a route must have.
    pub required_capabilities: BTreeSet<ModelCapability>,
    /// Dependencies (must be acyclic; validated before acceptance).
    pub depends_on: Vec<TaskId>,
    /// Lifecycle state.
    pub state: TaskState,
    /// Assigned worker.
    pub assigned_worker: Option<WorkerId>,
    /// Selected route.
    pub route: Option<RouteId>,
    /// Attempts so far.
    pub attempts: u32,
    /// Route escalations so far.
    pub escalations: u32,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update.
    pub updated_at: Timestamp,
    /// Recovery fence. Bumped by `begin_recovery`; rows written before it
    /// existed load as 0.
    #[serde(default)]
    pub generation: u64,
    /// Acceptance-criteria ledger with stable IDs, alongside `acceptance`
    /// (spec 8.2). Empty for tasks without one; absent from the serialized
    /// form then, so existing records and digests are unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub criteria: Vec<Criterion>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use TaskState::*;

    #[test]
    fn happy_path() {
        let s = Queued.transition(Assigned).unwrap();
        let s = s.transition(Running).unwrap();
        let s = s.transition(PendingReview).unwrap();
        let s = s.transition(Complete).unwrap();
        assert!(s.is_terminal());
    }

    #[test]
    fn terminal_states_are_final() {
        for t in [Complete, Failed, Canceled] {
            for n in [Queued, Running, Complete, Failed, Canceled] {
                assert!(!t.can_transition_to(&n), "{t:?} -> {n:?}");
            }
        }
    }

    #[test]
    fn illegal_transitions_are_rejected() {
        let err = Queued.transition(Complete).unwrap_err();
        assert_eq!(err.entity, "task");
        assert!(!Queued.can_transition_to(&Running));
        assert!(!Waiting(WaitReason::Peer).can_transition_to(&Waiting(WaitReason::Peer)));
        assert!(Waiting(WaitReason::Peer).can_transition_to(&Waiting(WaitReason::LocalCompute)));
    }

    #[test]
    fn serde_shape() {
        assert_eq!(
            serde_json::to_string(&Queued).unwrap(),
            r#"{"state":"queued"}"#
        );
        let w = Waiting(WaitReason::LocalCompute);
        let json = serde_json::to_string(&w).unwrap();
        assert_eq!(json, r#"{"state":"waiting","reason":"local_compute"}"#);
        assert_eq!(serde_json::from_str::<TaskState>(&json).unwrap(), w);
    }
}
