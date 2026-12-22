//! Runs and the run state machine.

use serde::{Deserialize, Serialize};

use crate::domain::plan::PlanReviewMode;
use crate::domain::security::ScopeRef;
use crate::domain::state::StateMachine;
use crate::ids::{CommitSha, PlanId, ProjectId, RunId, TeamName, WorkerId};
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
    /// Coordinator generation (spec 7.3, 7.5): bumped by each lead
    /// replacement, fencing the previous lead's coordination calls. Omitted
    /// while zero, so runs that never replaced their lead serialize as
    /// before.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub coordinator_generation: u64,
    /// The lead that acknowledged the current plan state with `ack_lead`
    /// and the coordinator generation it acknowledged (spec 7.3). Durable,
    /// so a restart keeps the acknowledged lead. Omitted while unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead_ack: Option<LeadAck>,
    /// Created to execute its plan once approved (ruling R26); a plan-only
    /// planning run is not. Durable, so a restart keeps it. Omitted while
    /// false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub execute_on_approval: bool,
    /// Minutes the operator added to the run deadline (`max_minutes`) with
    /// `recovery resume --extend-minutes` (spec 7.6). Omitted while zero, so
    /// runs that were never extended serialize as before.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub deadline_extension_minutes: u32,
}

/// A durable lead acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeadAck {
    /// The acknowledged lead.
    pub worker: WorkerId,
    /// The coordinator generation it holds.
    pub generation: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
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

    #[test]
    fn coordinator_generation_is_omitted_while_zero() {
        let t = Timestamp::from_unix_millis(1000).unwrap();
        let mut run = Run {
            id: RunId::new(),
            project: ProjectId::new("demo").unwrap(),
            team: TeamName::new("feature").unwrap(),
            mode: RunMode::Standard,
            goal: None,
            plan_id: None,
            plan_review: PlanReviewMode::Off,
            scope: None,
            base_commit: None,
            state: Running,
            created_at: t,
            updated_at: t,
            coordinator_generation: 0,
            lead_ack: None,
            execute_on_approval: false,
            deadline_extension_minutes: 0,
        };
        let old = serde_json::to_value(&run).unwrap();
        assert!(old.get("coordinator_generation").is_none());
        assert!(old.get("lead_ack").is_none());
        assert!(old.get("execute_on_approval").is_none());
        assert!(old.get("deadline_extension_minutes").is_none());
        let back: Run = serde_json::from_value(old).unwrap();
        assert_eq!(back, run);
        run.coordinator_generation = 2;
        run.execute_on_approval = true;
        let new = serde_json::to_value(&run).unwrap();
        assert_eq!(new["coordinator_generation"], 2);
        assert_eq!(new["execute_on_approval"], true);
        assert_eq!(serde_json::from_value::<Run>(new).unwrap(), run);
    }
}
