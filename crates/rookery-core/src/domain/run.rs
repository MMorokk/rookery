//! Runs and the run state machine.

use serde::{Deserialize, Serialize};

use crate::domain::plan::PlanReviewMode;
use crate::domain::security::ScopeRef;
use crate::domain::state::StateMachine;
use crate::ids::{CommitSha, PlanId, ProjectId, RunId, TeamName};
use crate::timestamp::Timestamp;

/// Run mode (spec 6.12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunMode {
    /// Ordinary development.
    #[default]
    Standard,
    /// Opt-in authorized defensive security work; requires an approved scope.
    Cybersecurity,
}

/// Run lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// Created and validated; nothing started.
    Pending,
    /// Planning/review/clarification in progress; no writers.
    Planning,
    /// Executing tasks.
    Running,
    /// Paused by the operator or a quota/budget condition.
    Paused,
    /// Stop requested; workers are being checkpointed/terminated.
    Stopping,
    /// Daemon restarted mid-run; awaiting reconciliation.
    Interrupted,
    /// Finished successfully.
    Completed,
    /// Finished unsuccessfully.
    Failed,
    /// Stopped by the operator.
    Canceled,
}

impl StateMachine for RunState {
    const ENTITY: &'static str = "run";

    fn can_transition_to(&self, next: &Self) -> bool {
        use RunState::*;
        matches!(
            (self, next),
            (Pending, Planning | Running | Canceled | Failed)
                | (
                    Planning,
                    Running | Paused | Stopping | Interrupted | Canceled | Failed
                )
                | (
                    Running,
                    Paused | Stopping | Interrupted | Completed | Failed
                )
                | (
                    Paused,
                    Running | Planning | Stopping | Interrupted | Canceled | Failed
                )
                | (Stopping, Canceled | Failed | Interrupted)
                | (
                    Interrupted,
                    Running | Planning | Paused | Stopping | Canceled | Failed
                )
        )
    }

    fn is_terminal(&self) -> bool {
        matches!(
            self,
            RunState::Completed | RunState::Failed | RunState::Canceled
        )
    }
}

/// A swarm run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    /// ID.
    pub id: RunId,
    /// Project.
    pub project: ProjectId,
    /// Team preset.
    pub team: TeamName,
    /// Mode.
    pub mode: RunMode,
    /// Goal text (untrusted user/model input; may be absent for plan-driven runs).
    pub goal: Option<String>,
    /// Plan driving the run.
    pub plan_id: Option<PlanId>,
    /// Effective plan-review mode.
    pub plan_review: PlanReviewMode,
    /// Approved security scope revision (cybersecurity mode).
    pub scope: Option<ScopeRef>,
    /// Base commit recorded at start.
    pub base_commit: Option<CommitSha>,
    /// Lifecycle state.
    pub state: RunState,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last update.
    pub updated_at: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::*;
    use RunState::*;

    #[test]
    fn lifecycle() {
        assert!(Pending.can_transition_to(&Planning));
        assert!(Running.can_transition_to(&Paused));
        assert!(Paused.can_transition_to(&Running));
        assert!(Interrupted.can_transition_to(&Running));
        assert!(Stopping.can_transition_to(&Canceled));
        assert!(
            Stopping.can_transition_to(&Interrupted),
            "checkpoint stop (and crash recovery during Stopping) ends Interrupted"
        );
        assert!(
            !Running.can_transition_to(&Canceled),
            "must stop via Stopping"
        );
        assert!(!Completed.can_transition_to(&Running));
        assert!(Completed.is_terminal());
    }
}
