//! Plan-review findings, clarification questions and decisions (spec 6.11.2).

use serde::{Deserialize, Serialize};

use crate::domain::provider::Actor;
use crate::ids::{
    CommitSha, DecisionId, FindingId, PlanId, QuestionId, RevisionNumber, RunId, TaskId,
};
use crate::timestamp::Timestamp;

/// Reviewer verdict on a plan revision or a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewVerdict {
    /// No blocking issues.
    Approve,
    /// Changes required.
    Revise,
    /// Fundamentally unacceptable.
    Reject,
}

/// Finding severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingSeverity {
    /// Must be resolved before approval.
    Blocking,
    /// Improvement; may be deferred.
    NonBlocking,
}

/// What happened to a finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "disposition", content = "reason", rename_all = "snake_case")]
pub enum FindingDisposition {
    /// Not yet addressed.
    Open,
    /// Lead accepted and revised.
    Accepted,
    /// Lead rejected, with reason.
    Rejected(String),
    /// Deferred for later.
    Deferred,
    /// Needs a user decision.
    UserDecisionNeeded,
}

/// A plan-review finding against an exact revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewFinding {
    /// ID.
    pub id: FindingId,
    /// Plan.
    pub plan_id: PlanId,
    /// Revision reviewed.
    pub revision: RevisionNumber,
    /// Severity.
    pub severity: FindingSeverity,
    /// Plan section or task key referenced.
    pub section_or_task: String,
    /// Evidence.
    pub evidence: String,
    /// Suggested change.
    pub suggested_change: String,
    /// Disposition.
    pub disposition: FindingDisposition,
    /// Lead's response / counterargument.
    pub response: Option<String>,
    /// Creation time.
    pub created_at: Timestamp,
}

/// A user answer to a clarification question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answer {
    /// Answer text.
    pub text: String,
    /// Who answered (always the operator).
    pub answered_by: Actor,
    /// When.
    pub answered_at: Timestamp,
}

/// A clarification question surfaced to the user (answered at most once).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClarificationQuestion {
    /// ID.
    pub id: QuestionId,
    /// Plan.
    pub plan_id: PlanId,
    /// Revision that raised it.
    pub revision: RevisionNumber,
    /// Question.
    pub question: String,
    /// Why the answer matters.
    pub why_needed: String,
    /// Options/trade-offs.
    pub options: Vec<String>,
    /// Recommended default, if safe.
    pub recommended_default: Option<String>,
    /// Whether it blocks writers.
    pub blocking: bool,
    /// Answer, once given.
    pub answer: Option<Answer>,
    /// Creation time.
    pub created_at: Timestamp,
}

/// What a decision was about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DecisionSubject {
    /// Answer to a clarification question.
    Clarification {
        /// Question.
        question_id: QuestionId,
    },
    /// Resolution of a disputed finding.
    Finding {
        /// Finding.
        finding_id: FindingId,
    },
    /// Route override / escalation.
    Routing {
        /// Task.
        task_id: TaskId,
    },
    /// Anything else.
    Other,
}

/// A persisted decision (`swarmctl decisions list`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    /// ID.
    pub id: DecisionId,
    /// Run, if run-scoped.
    pub run_id: Option<RunId>,
    /// Plan, if plan-scoped.
    pub plan_id: Option<PlanId>,
    /// Subject.
    pub subject: DecisionSubject,
    /// Summary of what was decided.
    pub summary: String,
    /// Who decided.
    pub decided_by: Actor,
    /// When.
    pub decided_at: Timestamp,
}

/// A code-review finding on a commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeReviewFinding {
    /// Severity.
    pub severity: FindingSeverity,
    /// File path, if specific.
    pub file: Option<String>,
    /// Line, if specific.
    pub line: Option<u32>,
    /// Description.
    pub summary: String,
}

/// Independent code review of an exact commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeReview {
    /// Task.
    pub task_id: TaskId,
    /// Reviewed commit.
    pub commit: CommitSha,
    /// Reviewer.
    pub reviewer: Actor,
    /// Verdict.
    pub verdict: ReviewVerdict,
    /// Findings.
    pub findings: Vec<CodeReviewFinding>,
    /// When.
    pub reviewed_at: Timestamp,
}
