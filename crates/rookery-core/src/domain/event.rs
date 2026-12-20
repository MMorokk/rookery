//! Append-only run events (the audit log and SSE stream source).

use serde::{Deserialize, Serialize};

use crate::digest::ContentDigest;
use crate::domain::approval::ApprovalState;
use crate::domain::budget::ReservationState;
use crate::domain::message::MessageState;
use crate::domain::plan::PlanState;
use crate::domain::provider::Actor;
use crate::domain::run::RunState;
use crate::domain::task::TaskState;
use crate::domain::worker::WorkerState;
use crate::ids::{
    ApprovalId, FindingId, MessageId, PlanId, ProfileName, ProjectId, QuestionId, ReservationId,
    RevisionNumber, RouteId, RunId, TaskId, TeamName, WorkerId,
};
use crate::policy::DenyCode;
use crate::timestamp::Timestamp;

/// Which output stream a worker line came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputStream {
    /// Normalized assistant output.
    Assistant,
    /// Process stderr (diagnostics).
    Stderr,
}

/// Event payload. New variants may be added (non-exhaustive).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum EventKind {
    /// A run was created.
    RunCreated {
        /// Project.
        project: ProjectId,
        /// Team.
        team: TeamName,
    },
    /// Run state changed.
    RunStateChanged {
        /// Previous state.
        from: RunState,
        /// New state.
        to: RunState,
        /// Human-readable reason.
        reason: Option<String>,
    },
    /// Task created.
    TaskCreated {
        /// Task.
        task_id: TaskId,
        /// Title.
        title: String,
    },
    /// Task state changed.
    TaskStateChanged {
        /// Task.
        task_id: TaskId,
        /// Previous state.
        from: TaskState,
        /// New state.
        to: TaskState,
        /// Reason.
        reason: Option<String>,
    },
    /// Assigned worker submitted an exact commit for task review.
    TaskResultSubmitted {
        /// Task.
        task_id: TaskId,
        /// Submitted commit.
        commit: crate::ids::CommitSha,
    },
    /// Worker spawned.
    WorkerSpawned {
        /// Worker.
        worker_id: WorkerId,
        /// Profile.
        profile: ProfileName,
        /// Route.
        route: Option<RouteId>,
    },
    /// Worker state changed.
    WorkerStateChanged {
        /// Worker.
        worker_id: WorkerId,
        /// Previous state.
        from: WorkerState,
        /// New state.
        to: WorkerState,
    },
    /// Redacted worker output line.
    WorkerOutput {
        /// Worker.
        worker_id: WorkerId,
        /// Stream.
        stream: OutputStream,
        /// Redacted text.
        text: String,
    },
    /// Message queued.
    MessageQueued {
        /// Message.
        message_id: MessageId,
        /// Sender.
        sender: Actor,
        /// Recipient.
        recipient: WorkerId,
    },
    /// Message delivery state changed.
    MessageStateChanged {
        /// Message.
        message_id: MessageId,
        /// New state.
        to: MessageState,
    },
    /// Plan revision created.
    PlanRevisionCreated {
        /// Plan.
        plan_id: PlanId,
        /// Revision.
        revision: RevisionNumber,
        /// Digest.
        digest: ContentDigest,
    },
    /// Plan state changed.
    PlanStateChanged {
        /// Plan.
        plan_id: PlanId,
        /// Previous state.
        from: PlanState,
        /// New state.
        to: PlanState,
    },
    /// Review finding recorded.
    ReviewFindingRecorded {
        /// Plan.
        plan_id: PlanId,
        /// Finding.
        finding_id: FindingId,
    },
    /// Clarification requested from the user.
    ClarificationRequested {
        /// Plan.
        plan_id: PlanId,
        /// Question.
        question_id: QuestionId,
    },
    /// Clarification answered.
    ClarificationAnswered {
        /// Plan.
        plan_id: PlanId,
        /// Question.
        question_id: QuestionId,
    },
    /// Approval requested.
    ApprovalRequested {
        /// Approval.
        approval_id: ApprovalId,
        /// Summary.
        summary: String,
    },
    /// Approval resolved.
    ApprovalResolved {
        /// Approval.
        approval_id: ApprovalId,
        /// Resolution.
        state: ApprovalState,
    },
    /// Route selected for a task.
    RouteSelected {
        /// Task.
        task_id: TaskId,
        /// Route.
        route: RouteId,
        /// Explanation.
        reason: String,
    },
    /// Route escalated at a checkpoint.
    RouteEscalated {
        /// Task.
        task_id: TaskId,
        /// Previous route.
        from: RouteId,
        /// New route.
        to: RouteId,
        /// Evidence/justification.
        reason: String,
    },
    /// Reservation state changed.
    ReservationChanged {
        /// Reservation.
        reservation_id: ReservationId,
        /// New state.
        state: ReservationState,
    },
    /// Policy denied an operation.
    PolicyDenied {
        /// Code.
        code: DenyCode,
        /// Message.
        message: String,
    },
    /// Sanitized diagnostic.
    Diagnostic {
        /// Level (`info`, `warn`, `error`).
        level: String,
        /// Redacted message.
        message: String,
    },
}

/// A stored event. `sequence` is a global, gap-free-per-store cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Cursor (assigned by the store, strictly increasing).
    pub sequence: u64,
    /// Run, if run-scoped.
    pub run_id: Option<RunId>,
    /// When it happened.
    pub at: Timestamp,
    /// Who caused it.
    pub actor: Actor,
    /// Payload.
    pub kind: EventKind,
}

/// Event to append; the store assigns `sequence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewEvent {
    /// Run, if run-scoped.
    pub run_id: Option<RunId>,
    /// When it happened.
    pub at: Timestamp,
    /// Who caused it.
    pub actor: Actor,
    /// Payload.
    pub kind: EventKind,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_round_trips() {
        let ev = Event {
            sequence: 7,
            run_id: Some(RunId::new()),
            at: Timestamp::from_unix_millis(0).unwrap(),
            actor: Actor::Daemon,
            kind: EventKind::TaskStateChanged {
                task_id: TaskId::new(),
                from: TaskState::Queued,
                to: TaskState::Assigned,
                reason: None,
            },
        };
        let json = serde_json::to_string(&ev).unwrap();
        assert!(json.contains(r#""type":"task_state_changed""#), "{json}");
        assert_eq!(serde_json::from_str::<Event>(&json).unwrap(), ev);
    }
}
