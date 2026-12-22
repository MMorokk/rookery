//! Domain model shared by every crate.

pub mod approval;
pub mod budget;
pub mod catalog;
pub mod criteria;
pub mod event;
pub mod message;
pub mod plan;
pub mod profile;
pub mod provider;
pub mod review;
pub mod run;
pub mod security;
pub mod state;
pub mod task;
pub mod worker;

pub use approval::{Approval, ApprovalState, ApprovalSubject};
pub use budget::{
    BudgetLimits, Currency, Money, Provenance, Reservation, ReservationKind, ReservationState,
    UsageRecord,
};
pub use catalog::{
    ApiPrice, CandidateEvaluation, CostInfo, LocalComputeCost, MeasuredQuality, ModelSelector,
    QuotaStatus, RouteDecision, RouteEntry,
};
pub use criteria::{CheckEvidence, Criterion, CriterionKind, CriterionStatus};
pub use event::{Event, EventKind, NewEvent, OutputStream};
pub use message::{
    KnowledgeEntry, Message, MessageKind, MessageState, NewMessage, MAX_KNOWLEDGE_VALUE_BYTES,
    MAX_MESSAGE_BODY_BYTES,
};
pub use plan::{Plan, PlanBasis, PlanContent, PlanReviewMode, PlanRevision, PlanState, PlanTask};
pub use profile::{ObservedIdentity, Profile, VerificationStatus};
pub use provider::{
    Actor, BillingMode, ComplexityBand, DataPolicy, HarnessKind, ModelCapability, ProviderKind,
    QualityTier, RiskLevel,
};
pub use review::{
    Answer, ClarificationQuestion, CodeReview, CodeReviewFinding, Decision, DecisionSubject,
    FindingDisposition, FindingSeverity, ReviewFinding, ReviewVerdict,
};
pub use run::{Run, RunMode, RunState};
pub use security::{ScopeDocument, ScopeRef, ScopeState, SecurityScope};
pub use state::StateMachine;
pub use task::{Task, TaskState, WaitReason};
pub use worker::{RoleKind, Worker, WorkerState};
