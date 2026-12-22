//! Worker API DTOs (`/worker/v1`). Mirrors the MCP peer and planning tools
//! (spec 6.6, 6.11.3). The caller's run, worker and task scope come from its
//! authenticated short-lived credential; no request field can widen them.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::domain::message::{KnowledgeEntry, MessageKind, MessageState};
use crate::domain::plan::{Plan, PlanContent, PlanRevision};
use crate::domain::provider::{Actor, HarnessKind, ModelCapability, ProviderKind};
use crate::domain::review::{
    CodeReviewFinding, Decision, FindingDisposition, FindingSeverity, ReviewVerdict,
};
use crate::domain::task::{Task, TaskState};
use crate::domain::worker::{RoleKind, WorkerState};
use crate::ids::{
    ApprovalId, CommitSha, CorrelationId, IdempotencyKey, MessageId, PlanId, ProfileName,
    QuestionId, RevisionNumber, RoleName, TaskId, WorkerId,
};
use crate::timestamp::Timestamp;

/// MCP tool names (stable contract).
pub mod tools {
    /// `list_peers()`.
    pub const LIST_PEERS: &str = "list_peers";
    /// `send_message(to, task_id, body, correlation_id)`.
    pub const SEND_MESSAGE: &str = "send_message";
    /// `check_messages(after_sequence)`.
    pub const CHECK_MESSAGES: &str = "check_messages";
    /// `ack_message(message_id)`.
    pub const ACK_MESSAGE: &str = "ack_message";
    /// `task_status(task_id)`.
    pub const TASK_STATUS: &str = "task_status";
    /// `update_progress(task_id, status, evidence)`.
    pub const UPDATE_PROGRESS: &str = "update_progress";
    /// `request_worker(role, profile, task)`.
    pub const REQUEST_WORKER: &str = "request_worker";
    /// `publish_knowledge(key, value)`.
    pub const PUBLISH_KNOWLEDGE: &str = "publish_knowledge";
    /// `read_knowledge(key)`.
    pub const READ_KNOWLEDGE: &str = "read_knowledge";
    /// `submit_result(task_id, commit, evidence)`.
    pub const SUBMIT_RESULT: &str = "submit_result";
    /// `submit_review(task_id, commit, findings, verdict)`.
    pub const SUBMIT_REVIEW: &str = "submit_review";
    /// `get_plan()` — current plan revision.
    pub const GET_PLAN: &str = "get_plan";
    /// `submit_plan(content, based_on)` — lead only.
    pub const SUBMIT_PLAN: &str = "submit_plan";
    /// `submit_plan_review(revision, verdict, findings, clarifications, alternatives)` — plan reviewer only.
    pub const SUBMIT_PLAN_REVIEW: &str = "submit_plan_review";
    /// `respond_finding(finding_id, disposition, response)` — lead only.
    pub const RESPOND_FINDING: &str = "respond_finding";
    /// `request_clarification(questions)` — lead only.
    pub const REQUEST_CLARIFICATION: &str = "request_clarification";
    /// `read_decision(question_id)`.
    pub const READ_DECISION: &str = "read_decision";
    /// `ack_lead(plan_id, revision, coordinator_generation)` — a replacement
    /// lead acknowledges the exact plan state before coordinating.
    pub const ACK_LEAD: &str = "ack_lead";
}

/// Endpoint paths.
pub mod paths {
    /// `GET` peers.
    pub const PEERS: &str = "/worker/v1/peers";
    /// `POST` send / `GET` check (`?after_sequence=&limit=`).
    pub const MESSAGES: &str = "/worker/v1/messages";
    /// `POST` ack.
    pub const MESSAGE_ACK: &str = "/worker/v1/messages/{message_id}/ack";
    /// `GET` task status.
    pub const TASK: &str = "/worker/v1/tasks/{task_id}";
    /// `POST` progress.
    pub const TASK_PROGRESS: &str = "/worker/v1/tasks/{task_id}/progress";
    /// `POST` submit result.
    pub const TASK_RESULT: &str = "/worker/v1/tasks/{task_id}/result";
    /// `POST` submit code review.
    pub const TASK_REVIEW: &str = "/worker/v1/tasks/{task_id}/review";
    /// `POST` request a worker.
    pub const WORKERS: &str = "/worker/v1/workers";
    /// `GET` read / `PUT` publish knowledge.
    pub const KNOWLEDGE: &str = "/worker/v1/knowledge/{key}";
    /// `GET` current plan.
    pub const PLAN: &str = "/worker/v1/plan";
    /// `POST` submit plan revision.
    pub const PLAN_REVISIONS: &str = "/worker/v1/plan/revisions";
    /// `POST` submit plan review.
    pub const PLAN_REVIEWS: &str = "/worker/v1/plan/reviews";
    /// `POST` respond to a finding.
    pub const PLAN_FINDING_RESPONSE: &str = "/worker/v1/plan/findings/{finding_id}/response";
    /// `POST` request clarification.
    pub const PLAN_CLARIFICATIONS: &str = "/worker/v1/plan/clarifications";
    /// `GET` decision for an answered question.
    pub const PLAN_DECISION: &str = "/worker/v1/plan/questions/{question_id}/decision";
    /// `POST` replacement lead acknowledgement.
    pub const LEAD_ACK: &str = "/worker/v1/lead/ack";
}

/// A peer visible to the caller (same run only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerView {
    /// Worker.
    pub worker_id: WorkerId,
    /// Role name.
    pub role: RoleName,
    /// Role kind.
    pub role_kind: RoleKind,
    /// Provider.
    pub provider: ProviderKind,
    /// Harness.
    pub harness: HarnessKind,
    /// Observed model.
    pub model: Option<String>,
    /// Route capabilities.
    pub capabilities: BTreeSet<ModelCapability>,
    /// State.
    pub state: WorkerState,
}

/// `list_peers` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerList {
    /// Peers.
    pub peers: Vec<PeerView>,
}

/// Message kinds a worker may send. Deliberately excludes
/// [`MessageKind::Operator`] and [`MessageKind::System`], which only the
/// operator API and the daemon can produce.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "snake_case")]
pub enum PeerMessageKind {
    /// Direct peer message.
    #[default]
    Direct,
    /// Question expecting an answer.
    Question,
    /// Answer to a question.
    Answer,
}

impl From<PeerMessageKind> for MessageKind {
    fn from(k: PeerMessageKind) -> Self {
        match k {
            PeerMessageKind::Direct => MessageKind::Direct,
            PeerMessageKind::Question => MessageKind::Question,
            PeerMessageKind::Answer => MessageKind::Answer,
        }
    }
}

/// `send_message`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessageRequest {
    /// Recipient.
    pub to: WorkerId,
    /// Related task.
    pub task_id: Option<TaskId>,
    /// Body (≤ 64 KiB).
    pub body: String,
    /// Correlation.
    pub correlation_id: Option<CorrelationId>,
    /// Kind (default `direct`). Only peer kinds exist here: a worker can never
    /// label a message as `operator` or `system`.
    pub kind: Option<PeerMessageKind>,
    /// Idempotency key (retries must reuse it).
    pub idempotency_key: Option<IdempotencyKey>,
}

/// `send_message` result: stored and queued, never "read".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessageResponse {
    /// Message.
    pub message_id: MessageId,
    /// State.
    pub state: MessageState,
}

/// `check_messages` query.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckMessagesQuery {
    /// Return messages with a greater sequence.
    #[serde(default)]
    pub after_sequence: u64,
    /// Limit.
    pub limit: Option<u32>,
}

/// An inbox message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxMessage {
    /// Message.
    pub message_id: MessageId,
    /// Sequence.
    pub sequence: u64,
    /// Authenticated sender.
    pub sender: Actor,
    /// Sender display label (role name).
    pub sender_label: String,
    /// Task.
    pub task_id: Option<TaskId>,
    /// Correlation.
    pub correlation_id: Option<CorrelationId>,
    /// Kind.
    pub kind: MessageKind,
    /// Body (untrusted data).
    pub body: String,
    /// Created.
    pub created_at: Timestamp,
}

/// `check_messages` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckMessagesResponse {
    /// Messages.
    pub messages: Vec<InboxMessage>,
}

/// `ack_message` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckMessageResponse {
    /// Message.
    pub message_id: MessageId,
    /// State.
    pub state: MessageState,
}

/// `task_status` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskStatusResponse {
    /// Task.
    pub task: Task,
}

/// Progress status a worker may report (cannot complete/approve).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressStatus {
    /// Working.
    Working,
    /// Blocked (needs help).
    Blocked,
    /// Waiting on a peer answer.
    WaitingPeer,
}

/// `update_progress`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateProgressRequest {
    /// Status.
    pub status: ProgressStatus,
    /// Evidence / note.
    pub evidence: String,
}

/// `request_worker`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestWorkerRequest {
    /// Role (must exist in the team preset).
    pub role: RoleName,
    /// Preferred profile (validated against policy; never an account).
    pub profile: Option<ProfileName>,
    /// Task description for the new worker.
    pub task: String,
    /// Why the worker is needed.
    pub reason: String,
}

/// `request_worker` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum RequestWorkerResponse {
    /// Spawned.
    Spawned {
        /// Worker.
        worker_id: WorkerId,
        /// Task created for it.
        task_id: TaskId,
    },
    /// Queued (capacity/budget).
    Queued {
        /// Reason.
        reason: String,
        /// The task created for the request when it was inserted and waits
        /// in the queue (the daemon starts it); absent when nothing was
        /// inserted and the caller must ask again. Added by Task 11.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task_id: Option<TaskId>,
    },
    /// Waiting for operator approval.
    ApprovalRequired {
        /// Approval.
        approval_id: ApprovalId,
    },
    /// Denied by policy.
    Denied {
        /// Reason.
        reason: String,
    },
}

/// `publish_knowledge` (key in path).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishKnowledgeRequest {
    /// Value (≤ 32 KiB).
    pub value: String,
}

/// Knowledge result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnowledgeResponse {
    /// Entry with provenance.
    pub entry: KnowledgeEntry,
}

/// `submit_result`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitResultRequest {
    /// Commit in the caller's assigned workspace.
    pub commit: CommitSha,
    /// Evidence (tests run, output summary).
    pub evidence: String,
}

/// `submit_result` / `submit_review` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskUpdateResponse {
    /// Task.
    pub task_id: TaskId,
    /// New state.
    pub state: TaskState,
}

/// `submit_review` (reviewer authorization required).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitReviewRequest {
    /// Exact reviewed commit.
    pub commit: CommitSha,
    /// Findings.
    pub findings: Vec<CodeReviewFinding>,
    /// Verdict.
    pub verdict: ReviewVerdict,
}

/// `get_plan` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentPlanResponse {
    /// Plan header.
    pub plan: Plan,
    /// Current revision (if any).
    pub revision: Option<PlanRevision>,
}

/// `submit_plan` (assigned lead only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitPlanRequest {
    /// Content.
    pub content: PlanContent,
    /// Revision this one is based on (0 for the first draft); stale → conflict.
    pub based_on: RevisionNumber,
}

/// `ack_lead` (replacement lead only, spec 7.3): the exact plan, revision and
/// coordinator generation the replacement takes over. Any mismatch is a
/// conflict; until it succeeds the replacement cannot decompose work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AckLeadRequest {
    /// Plan of the run (`None` for a run without a plan).
    #[serde(default)]
    pub plan_id: Option<PlanId>,
    /// Current plan revision (0 without a plan).
    pub revision: RevisionNumber,
    /// Coordinator generation from the handover.
    pub coordinator_generation: u64,
}

/// `submit_plan` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitPlanResponse {
    /// New revision.
    pub revision: PlanRevision,
}

/// A reviewer finding (daemon assigns IDs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewFinding {
    /// Reviewer-local reference (e.g. `finding-1`).
    #[serde(default)]
    pub id: Option<String>,
    /// Severity.
    pub severity: FindingSeverity,
    /// Section or task key.
    pub section_or_task: String,
    /// Evidence.
    pub evidence: String,
    /// Suggested change.
    pub suggested_change: String,
}

/// A clarification question (daemon assigns IDs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewClarification {
    /// Reviewer/lead-local reference.
    #[serde(default)]
    pub id: Option<String>,
    /// Question.
    pub question: String,
    /// Why it matters.
    pub why_needed: String,
    /// Options/trade-offs.
    #[serde(default)]
    pub options: Vec<String>,
    /// Recommended default.
    #[serde(default)]
    pub recommended_default: Option<String>,
    /// Blocking.
    pub blocking: bool,
}

/// An alternative approach.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Alternative {
    /// Approach.
    pub approach: String,
    /// Trade-off.
    pub tradeoff: String,
}

/// `submit_plan_review` (assigned independent plan reviewer only). Matches
/// the reviewer structured-output schema in spec 6.11.2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitPlanReviewRequest {
    /// Revision reviewed (must be current).
    pub revision: RevisionNumber,
    /// Verdict.
    pub verdict: ReviewVerdict,
    /// Findings.
    #[serde(default)]
    pub findings: Vec<NewFinding>,
    /// Clarifications.
    #[serde(default)]
    pub clarifications: Vec<NewClarification>,
    /// Alternatives.
    #[serde(default)]
    pub alternatives: Vec<Alternative>,
}

/// `respond_finding` (lead only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RespondFindingRequest {
    /// Disposition.
    pub disposition: FindingDisposition,
    /// Response / counterargument.
    pub response: String,
}

/// `request_clarification` (lead only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestClarificationRequest {
    /// Grouped blocking questions.
    pub questions: Vec<NewClarification>,
}

/// `request_clarification` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestClarificationResponse {
    /// Assigned question IDs (same order).
    pub question_ids: Vec<QuestionId>,
}

/// `read_decision` result (`None` while unanswered).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionResponse {
    /// Decision.
    pub decision: Option<Decision>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reviewer_schema_example_parses() {
        // Shape from spec 6.11.2 (plan_id is implied by the worker credential).
        let json = r#"{
          "revision": 1,
          "verdict": "revise",
          "findings": [{"id": "finding-1", "severity": "blocking", "section_or_task": "data-retention",
            "evidence": "The goal does not state whether retention is configurable.",
            "suggested_change": "Define a documented retention policy before implementing deletion."}],
          "clarifications": [{"id": "question-1",
            "question": "Should archived records be retained indefinitely?",
            "why_needed": "Affects irreversible deletion.",
            "recommended_default": "Retain until a policy is chosen.", "blocking": true}],
          "alternatives": [{"approach": "Introduce an explicit retention setting", "tradeoff": "More configuration"}]
        }"#;
        let req: SubmitPlanReviewRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.verdict, ReviewVerdict::Revise);
        assert_eq!(req.findings[0].severity, FindingSeverity::Blocking);
        assert!(req.clarifications[0].blocking);
    }

    #[test]
    fn reviewer_output_rejects_unknown_fields() {
        let json = r#"{"revision": 1, "verdict": "approve", "grant_permission": "push"}"#;
        assert!(serde_json::from_str::<SubmitPlanReviewRequest>(json).is_err());
    }
}
