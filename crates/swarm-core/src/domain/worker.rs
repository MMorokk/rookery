//! Workers (supervised agent slots).

use serde::{Deserialize, Serialize};

use crate::domain::profile::ObservedIdentity;
use crate::domain::provider::{HarnessKind, ProviderKind};
use crate::domain::state::StateMachine;
use crate::ids::{
    ProcessId, ProfileName, RoleName, RouteId, RunId, SessionId, TaskId, WorkerId, WorkspaceId,
};
use crate::timestamp::Timestamp;

/// Functional role kind (spec 6.5 `role = "..."`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum RoleKind {
    /// Lead: decomposes goals, coordinates, requests workers.
    Coordinator,
    /// Implementer with write access to its own checkout.
    Developer,
    /// Writes tests in its own checkout.
    TestAuthor,
    /// Independent code reviewer (read-only checkout).
    Reviewer,
    /// Independent plan reviewer (read-only, plan-scoped).
    PlanReviewer,
}

impl RoleKind {
    /// Whether the role writes to a checkout (needs a unique writable workspace).
    pub fn is_writer(self) -> bool {
        matches!(self, RoleKind::Developer | RoleKind::TestAuthor)
    }
}

/// Worker lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerState {
    /// Runtime provisioned, process launching, identity not yet verified.
    Starting,
    /// Alive, no active turn.
    Idle,
    /// Executing a turn.
    Busy,
    /// Paused by the operator or a quota condition.
    Paused,
    /// Being checkpointed/terminated.
    Stopping,
    /// Process tree confirmed gone.
    Exited,
    /// Crashed or failed verification.
    Failed,
    /// Not found on reconciliation after restart; must be confirmed gone.
    Lost,
}

impl StateMachine for WorkerState {
    const ENTITY: &'static str = "worker";

    fn can_transition_to(&self, next: &Self) -> bool {
        use WorkerState::*;
        matches!(
            (self, next),
            (Starting, Idle | Busy | Stopping | Failed | Lost)
                | (Idle, Busy | Paused | Stopping | Failed | Lost)
                | (Busy, Idle | Paused | Stopping | Failed | Lost)
                | (Paused, Idle | Busy | Stopping | Failed | Lost)
                | (Stopping, Exited | Failed | Lost)
                | (Lost, Exited | Failed)
        )
    }

    fn is_terminal(&self) -> bool {
        matches!(self, WorkerState::Exited | WorkerState::Failed)
    }
}

/// A supervised worker slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Worker {
    /// ID (`AGENT_ID` in the CLI).
    pub id: WorkerId,
    /// Owning run.
    pub run_id: RunId,
    /// Role key in the team preset.
    pub role: RoleName,
    /// Role kind.
    pub role_kind: RoleKind,
    /// Profile (fixed for the worker's lifetime).
    pub profile: ProfileName,
    /// Route (fixed for the worker's lifetime; changes create a new worker).
    pub route: Option<RouteId>,
    /// Provider.
    pub provider: ProviderKind,
    /// Harness.
    pub harness: HarnessKind,
    /// Current task.
    pub task_id: Option<TaskId>,
    /// Lifecycle state.
    pub state: WorkerState,
    /// Provider-native session/thread ID for resume.
    pub session_id: Option<SessionId>,
    /// Provisioned workspace.
    pub workspace: Option<WorkspaceId>,
    /// Supervised process handle.
    pub process: Option<ProcessId>,
    /// Restarts so far (bounded by `max_restarts_per_worker`).
    pub restarts: u32,
    /// Identity observed before task content was sent.
    pub observed_identity: Option<ObservedIdentity>,
    /// Last activity.
    pub last_activity: Option<Timestamp>,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update.
    pub updated_at: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::*;
    use WorkerState::*;

    #[test]
    fn lifecycle() {
        assert!(Starting.can_transition_to(&Idle));
        assert!(Busy.can_transition_to(&Idle));
        assert!(Stopping.can_transition_to(&Exited));
        assert!(Lost.can_transition_to(&Exited));
        assert!(!Exited.can_transition_to(&Starting));
        assert!(!Idle.can_transition_to(&Exited), "must stop via Stopping");
    }

    #[test]
    fn writer_roles() {
        assert!(RoleKind::Developer.is_writer());
        assert!(!RoleKind::Reviewer.is_writer());
        assert_eq!(
            serde_json::to_string(&RoleKind::TestAuthor).unwrap(),
            "\"test-author\""
        );
    }
}
