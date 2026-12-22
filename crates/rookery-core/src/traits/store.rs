//! Persistence contract (implemented by `rookery-store` on SQLite).
//!
//! Split into small repository traits; [`Store`] combines them. Rules every
//! implementation must honor:
//!
//! * State changes are compare-and-set: `transition_*`/`update_*` take the
//!   expected current state and fail with [`StoreError::Conflict`] if it
//!   differs, and with [`StoreError::Transition`] if the transition is illegal
//!   per [`crate::domain::StateMachine`].
//! * IDs and timestamps inside passed records are authoritative (callers use
//!   a [`crate::traits::Clock`]); sequences are assigned by the store.
//! * Message enqueue is idempotent on `(run_id, sender, idempotency_key)`; a
//!   matching key with different content (see [`Message::matches_request`])
//!   is [`StoreError::Conflict`].
//! * Reservations are checked and inserted atomically: concurrent callers can
//!   never overbook [`BudgetLimits`]. Inference-slot pools are machine-wide, so
//!   the check and insert are serialized across **all** runs
//!   ([`BudgetLimits::admits`] is the reference rule).
//! * Implementations never store credentials; text fields arrive redacted.

use std::path::Path;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::digest::ContentDigest;
use crate::domain::approval::{Approval, ApprovalState};
use crate::domain::budget::{
    BudgetLimits, Reservation, ReservationKind, ReservationState, UsageRecord,
};
use crate::domain::catalog::RouteDecision;
use crate::domain::event::{Event, NewEvent};
use crate::domain::message::{KnowledgeEntry, Message, MessageState, NewMessage};
use crate::domain::plan::{Plan, PlanRevision, PlanState};
use crate::domain::profile::Profile;
use crate::domain::provider::Actor;
use crate::domain::review::{
    Answer, ClarificationQuestion, CodeReview, Decision, FindingDisposition, ReviewFinding,
};
use crate::domain::run::{Run, RunState};
use crate::domain::security::{ScopeState, SecurityScope};
use crate::domain::task::{Task, TaskState};
use crate::domain::worker::{Worker, WorkerState};
use crate::error::{ErrorCode, InvalidTransition};
use crate::ids::{
    ApprovalId, AttemptId, FindingId, MessageId, OperationId, PlanId, ProcessId, ProfileName,
    ProjectId, QuestionId, ReservationId, RevisionNumber, RouteId, RunId, ScopeId, TaskId,
    WorkerId, WorkspaceId,
};
use crate::resilience::{
    AttemptRecord, CooldownRecord, EffectIntent, EffectState, FailoverCounters, FailoverDelta,
    RecoveryRecord, RecoveryState, UsageKey,
};
use crate::timestamp::Timestamp;
use crate::traits::runtime::{ProcessIdentity, Workspace};

/// Storage error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// Entity not found.
    #[error("{entity} `{id}` not found")]
    NotFound {
        /// Entity kind.
        entity: &'static str,
        /// ID.
        id: String,
    },
    /// Compare-and-set or uniqueness conflict.
    #[error("conflict: {0}")]
    Conflict(String),
    /// Illegal state transition.
    #[error(transparent)]
    Transition(#[from] InvalidTransition),
    /// Reservation would exceed limits.
    #[error("capacity exceeded: {0}")]
    CapacityExceeded(String),
    /// Another daemon holds the state lock.
    #[error("state directory is locked by another daemon: {0}")]
    Locked(String),
    /// Database/backend failure (sanitized).
    #[error("storage backend error: {0}")]
    Backend(String),
    /// The record violates a bound the store enforces (e.g. an oversized
    /// message body or an empty idempotency key). Added by Task 2.
    #[error("invalid record: {0}")]
    Invalid(String),
}

impl StoreError {
    /// API error code.
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::NotFound { .. } => ErrorCode::NotFound,
            Self::Conflict(_)
            | Self::Transition(_)
            | Self::Locked(_)
            | Self::CapacityExceeded(_) => ErrorCode::Conflict,
            Self::Backend(_) => ErrorCode::Internal,
            Self::Invalid(_) => ErrorCode::BadRequest,
        }
    }
}

/// Result alias.
pub type StoreResult<T> = Result<T, StoreError>;

/// Run listing filter.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunFilter {
    /// Only this project.
    pub project: Option<ProjectId>,
    /// Only these states (empty: all).
    pub states: Vec<RunState>,
    /// Max results (newest first).
    pub limit: Option<u32>,
}

/// Runs.
#[async_trait]
pub trait RunStore: Send + Sync {
    /// Insert a new run.
    async fn insert_run(&self, run: &Run) -> StoreResult<()>;
    /// Get a run.
    async fn get_run(&self, id: RunId) -> StoreResult<Run>;
    /// List runs, newest first.
    async fn list_runs(&self, filter: &RunFilter) -> StoreResult<Vec<Run>>;
    /// CAS state transition.
    async fn transition_run(
        &self,
        id: RunId,
        from: RunState,
        to: RunState,
        at: Timestamp,
    ) -> StoreResult<Run>;
}

/// Tasks and code reviews.
#[async_trait]
pub trait TaskStore: Send + Sync {
    /// Insert tasks atomically (all or nothing).
    async fn insert_tasks(&self, tasks: &[Task]) -> StoreResult<()>;
    /// Get a task.
    async fn get_task(&self, id: TaskId) -> StoreResult<Task>;
    /// Tasks of a run, in creation order.
    async fn list_tasks(&self, run: RunId) -> StoreResult<Vec<Task>>;
    /// CAS state transition.
    async fn transition_task(
        &self,
        id: TaskId,
        from: TaskState,
        to: TaskState,
        at: Timestamp,
    ) -> StoreResult<Task>;
    /// Replace mutable fields (assignment, route, counters) if state still equals `expected`.
    async fn update_task(&self, task: &Task, expected: TaskState) -> StoreResult<()>;
    /// Record an independent code review.
    async fn insert_code_review(&self, review: &CodeReview) -> StoreResult<()>;
    /// Code reviews of a task, oldest first.
    async fn list_code_reviews(&self, task: TaskId) -> StoreResult<Vec<CodeReview>>;
    /// Compare-and-set the task's criteria ledger: `Conflict` unless the
    /// stored ledger equals `expected`. The only write that changes a
    /// ledger (`update_task` refuses a snapshot whose ledger differs).
    /// Added by Task 11 fix round 1.
    async fn update_criteria(
        &self,
        _task: TaskId,
        _expected: &[crate::domain::criteria::Criterion],
        _criteria: &[crate::domain::criteria::Criterion],
        _at: Timestamp,
    ) -> StoreResult<Task> {
        unsupported()
    }
}

/// Workers.
#[async_trait]
pub trait WorkerStore: Send + Sync {
    /// Insert a worker.
    async fn insert_worker(&self, worker: &Worker) -> StoreResult<()>;
    /// Get a worker.
    async fn get_worker(&self, id: WorkerId) -> StoreResult<Worker>;
    /// Workers of a run.
    async fn list_workers(&self, run: RunId) -> StoreResult<Vec<Worker>>;
    /// Replace mutable fields if state still equals `expected` (state change validated).
    async fn update_worker(&self, worker: &Worker, expected: WorkerState) -> StoreResult<()>;
}

/// Durable messages.
#[async_trait]
pub trait MessageStore: Send + Sync {
    /// Enqueue; returns `(message, inserted)`. Deduplicates on
    /// `(run_id, sender, idempotency_key)`: an identical repeat returns the
    /// existing message with `inserted = false`; the same key with different
    /// recipient/task/correlation/kind/body is [`StoreError::Conflict`]. Keys
    /// of different senders never interact.
    async fn enqueue_message(
        &self,
        message: &NewMessage,
        at: Timestamp,
    ) -> StoreResult<(Message, bool)>;
    /// Get a message.
    async fn get_message(&self, id: MessageId) -> StoreResult<Message>;
    /// Unacked messages (pending or delivered) for a recipient with
    /// `sequence > after_sequence`, ascending. Because requeued messages get a
    /// fresh sequence, a cursor never hides a redelivery.
    async fn inbox(
        &self,
        recipient: WorkerId,
        after_sequence: u64,
        limit: u32,
    ) -> StoreResult<Vec<Message>>;
    /// CAS delivery state change (increments `attempts` on `Delivered`).
    async fn transition_message(
        &self,
        id: MessageId,
        from: MessageState,
        to: MessageState,
        at: Timestamp,
    ) -> StoreResult<Message>;
    /// Acknowledge; [`StoreError::Conflict`] if `recipient` is not the recipient.
    async fn ack_message(
        &self,
        id: MessageId,
        recipient: WorkerId,
        at: Timestamp,
    ) -> StoreResult<Message>;
    /// Move `Delivered` messages delivered before `before` back to `Pending`
    /// (redelivery after backoff/restart), assigning each the next
    /// per-recipient sequence exactly as [`Message::requeued`] does, so it
    /// reappears after any `after_sequence` cursor. Returns how many.
    async fn requeue_unacked(&self, run: RunId, before: Timestamp) -> StoreResult<u64>;
    /// Re-address every `Pending` message of `from` to `to`, keeping each
    /// message id and giving it the next per-recipient sequence of `to`
    /// (recovery handoff, spec 7.9). Returns the ids moved, oldest first.
    async fn readdress_pending(
        &self,
        _from: WorkerId,
        _to: WorkerId,
    ) -> StoreResult<Vec<MessageId>> {
        unsupported()
    }
    /// Messages of a run (dashboard), ascending by creation.
    async fn list_messages(&self, run: RunId, limit: u32) -> StoreResult<Vec<Message>>;
}

/// Append-only events.
#[async_trait]
pub trait EventStore: Send + Sync {
    /// Append; assigns the next sequence.
    async fn append_event(&self, event: &NewEvent) -> StoreResult<Event>;
    /// Events with `sequence > after`, optionally for one run, ascending.
    async fn read_events(
        &self,
        after: u64,
        run: Option<RunId>,
        limit: u32,
    ) -> StoreResult<Vec<Event>>;
}

/// Plans, revisions, findings, questions and decisions.
#[async_trait]
pub trait PlanStore: Send + Sync {
    /// Insert a plan header.
    async fn insert_plan(&self, plan: &Plan) -> StoreResult<()>;
    /// Get a plan.
    async fn get_plan(&self, id: PlanId) -> StoreResult<Plan>;
    /// Plans of a project, newest first.
    async fn list_plans(&self, project: &ProjectId) -> StoreResult<Vec<Plan>>;
    /// Replace mutable plan fields if state still equals `expected`.
    async fn update_plan(&self, plan: &Plan, expected: PlanState) -> StoreResult<()>;
    /// Append an immutable revision; must be exactly `current_revision + 1`.
    /// Atomically updates the plan's `current_revision`.
    async fn append_revision(&self, revision: &PlanRevision) -> StoreResult<()>;
    /// Get a revision.
    async fn get_revision(
        &self,
        plan: PlanId,
        revision: RevisionNumber,
    ) -> StoreResult<PlanRevision>;
    /// All revisions, ascending.
    async fn list_revisions(&self, plan: PlanId) -> StoreResult<Vec<PlanRevision>>;
    /// Insert review findings atomically.
    async fn insert_findings(&self, findings: &[ReviewFinding]) -> StoreResult<()>;
    /// Update a finding's disposition and lead response.
    async fn update_finding(
        &self,
        id: FindingId,
        disposition: &FindingDisposition,
        response: Option<&str>,
    ) -> StoreResult<ReviewFinding>;
    /// Findings for a plan (optionally one revision).
    async fn list_findings(
        &self,
        plan: PlanId,
        revision: Option<RevisionNumber>,
    ) -> StoreResult<Vec<ReviewFinding>>;
    /// Insert a clarification question.
    async fn insert_question(&self, question: &ClarificationQuestion) -> StoreResult<()>;
    /// Answer once; [`StoreError::Conflict`] if already answered.
    async fn answer_question(
        &self,
        id: QuestionId,
        answer: &Answer,
    ) -> StoreResult<ClarificationQuestion>;
    /// Questions of a plan.
    async fn list_questions(
        &self,
        plan: PlanId,
        unanswered_only: bool,
    ) -> StoreResult<Vec<ClarificationQuestion>>;
    /// Record a decision.
    async fn insert_decision(&self, decision: &Decision) -> StoreResult<()>;
    /// Decisions for a run and/or plan.
    async fn list_decisions(
        &self,
        run: Option<RunId>,
        plan: Option<PlanId>,
    ) -> StoreResult<Vec<Decision>>;
}

/// Approvals.
#[async_trait]
pub trait ApprovalStore: Send + Sync {
    /// Insert a pending approval.
    async fn insert_approval(&self, approval: &Approval) -> StoreResult<()>;
    /// Get an approval.
    async fn get_approval(&self, id: ApprovalId) -> StoreResult<Approval>;
    /// Resolve a pending approval (CAS on `Pending`, or `Granted` → `Revoked`).
    async fn resolve_approval(
        &self,
        id: ApprovalId,
        to: ApprovalState,
        by: &Actor,
        reason: Option<&str>,
        at: Timestamp,
    ) -> StoreResult<Approval>;
    /// Approvals filtered by state and/or run.
    async fn list_approvals(
        &self,
        state: Option<ApprovalState>,
        run: Option<RunId>,
    ) -> StoreResult<Vec<Approval>>;
    /// Mark granted/pending approvals of a plan whose digest differs from `current` as `Stale`.
    async fn invalidate_plan_approvals(
        &self,
        plan: PlanId,
        current: &ContentDigest,
        at: Timestamp,
    ) -> StoreResult<u64>;
    /// Same for a security scope.
    async fn invalidate_scope_approvals(
        &self,
        scope: ScopeId,
        current: &ContentDigest,
        at: Timestamp,
    ) -> StoreResult<u64>;
}

/// Reservation request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationRequest {
    /// Run.
    pub run_id: RunId,
    /// Task.
    pub task_id: Option<TaskId>,
    /// Route.
    pub route: Option<RouteId>,
    /// What to hold.
    pub kind: ReservationKind,
    /// For a metered spend hold: the verified price it was estimated at
    /// (kept on the reservation for settlement).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<crate::domain::catalog::ApiPrice>,
}

/// Budgets, reservations, usage and routing decisions.
#[async_trait]
pub trait BudgetStore: Send + Sync {
    /// Atomically check `limits` with [`BudgetLimits::admits`] semantics and
    /// insert: worker slots and spend against the run's held reservations,
    /// `InferenceSlot { pool }` against held slots of that pool in **every**
    /// run. [`StoreError::CapacityExceeded`] if it would overbook.
    async fn reserve(
        &self,
        request: &ReservationRequest,
        limits: &BudgetLimits,
        at: Timestamp,
    ) -> StoreResult<Reservation>;
    /// CAS `Held` → `Consumed`/`Released`.
    async fn settle_reservation(
        &self,
        id: ReservationId,
        to: ReservationState,
        at: Timestamp,
    ) -> StoreResult<Reservation>;
    /// Reservations of a run (optionally by state).
    async fn list_reservations(
        &self,
        run: RunId,
        state: Option<ReservationState>,
    ) -> StoreResult<Vec<Reservation>>;
    /// Record usage.
    async fn record_usage(&self, usage: &UsageRecord) -> StoreResult<()>;
    /// Usage of a run.
    async fn list_usage(&self, run: RunId) -> StoreResult<Vec<UsageRecord>>;
    /// Persist a routing decision.
    async fn record_route_decision(&self, decision: &RouteDecision) -> StoreResult<()>;
    /// Routing decisions for a task, oldest first.
    async fn list_route_decisions(
        &self,
        run: RunId,
        task: TaskId,
    ) -> StoreResult<Vec<RouteDecision>>;
}

/// Profile registry.
#[async_trait]
pub trait ProfileStore: Send + Sync {
    /// Insert or replace.
    async fn upsert_profile(&self, profile: &Profile) -> StoreResult<()>;
    /// Get.
    async fn get_profile(&self, name: &ProfileName) -> StoreResult<Profile>;
    /// List.
    async fn list_profiles(&self) -> StoreResult<Vec<Profile>>;
    /// Whether a non-terminal run has a worker using the profile.
    async fn profile_in_active_use(&self, name: &ProfileName) -> StoreResult<bool>;
    /// Rename; [`StoreError::Conflict`] if in active use or `new` exists.
    async fn rename_profile(&self, old: &ProfileName, new: &ProfileName) -> StoreResult<()>;
    /// Remove metadata only (never provider credentials); Conflict if in active use.
    async fn remove_profile(&self, name: &ProfileName) -> StoreResult<()>;
}

/// Security scopes.
#[async_trait]
pub trait ScopeStore: Send + Sync {
    /// Insert a revision (must be the next revision for the scope).
    async fn insert_scope_revision(&self, scope: &SecurityScope) -> StoreResult<()>;
    /// Get a revision (latest if `None`).
    async fn get_scope(
        &self,
        id: ScopeId,
        revision: Option<RevisionNumber>,
    ) -> StoreResult<SecurityScope>;
    /// CAS state change of a revision.
    async fn transition_scope(
        &self,
        id: ScopeId,
        revision: RevisionNumber,
        from: ScopeState,
        to: ScopeState,
    ) -> StoreResult<SecurityScope>;
    /// Latest revision of each scope in a project.
    async fn list_scopes(&self, project: &ProjectId) -> StoreResult<Vec<SecurityScope>>;
}

/// Run-scoped knowledge.
#[async_trait]
pub trait KnowledgeStore: Send + Sync {
    /// Insert or replace a key.
    async fn put_knowledge(&self, entry: &KnowledgeEntry) -> StoreResult<()>;
    /// Get a key.
    async fn get_knowledge(&self, run: RunId, key: &str) -> StoreResult<KnowledgeEntry>;
}

/// Liveness of a persisted process record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessRecordState {
    /// Believed running.
    Running,
    /// Confirmed exited (tree gone).
    Exited,
}

/// Persisted process handle for restart reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessRecord {
    /// Handle ID.
    pub id: ProcessId,
    /// Worker.
    pub worker_id: WorkerId,
    /// Workspace.
    pub workspace_id: WorkspaceId,
    /// Identity.
    pub identity: ProcessIdentity,
    /// State.
    pub state: ProcessRecordState,
    /// Launch idempotency key (crash reconciliation; avoids duplicate workers).
    pub launch_key: String,
    /// Started.
    pub started_at: Timestamp,
}

/// Workspaces and process handles.
#[async_trait]
pub trait RuntimeRecordStore: Send + Sync {
    /// Insert or replace a workspace record.
    async fn upsert_workspace(&self, workspace: &Workspace) -> StoreResult<()>;
    /// Get a workspace.
    async fn get_workspace(&self, id: WorkspaceId) -> StoreResult<Workspace>;
    /// Insert a process record; Conflict if `launch_key` already exists.
    async fn insert_process(&self, record: &ProcessRecord) -> StoreResult<()>;
    /// Mark exited.
    async fn mark_process_exited(&self, id: ProcessId) -> StoreResult<()>;
    /// All records still `Running` (to reconcile at startup).
    async fn list_running_processes(&self) -> StoreResult<Vec<ProcessRecord>>;
    // Resilience state (migration 0002): health registry, recovery fence,
    // dispatch intents, usage idempotency, effect intents. Defaults report the
    // store as unsupported so existing implementors stay source compatible.
    /// Insert or replace the health of a bucket.
    async fn upsert_cooldown(&self, _rec: &CooldownRecord) -> StoreResult<()> {
        unsupported()
    }
    /// All bucket health records.
    async fn list_cooldowns(&self) -> StoreResult<Vec<CooldownRecord>> {
        unsupported()
    }
    /// CAS on the task generation: `Conflict` unless it equals
    /// `expected_generation`. Bumps the generation by one and writes the
    /// record (stamped with the new generation) in one transaction.
    async fn begin_recovery(
        &self,
        _rec: &RecoveryRecord,
        _expected_generation: u64,
    ) -> StoreResult<()> {
        unsupported()
    }
    /// The task's recovery record, if one exists.
    async fn get_recovery(&self, _task: TaskId) -> StoreResult<Option<RecoveryRecord>> {
        unsupported()
    }
    /// CAS the recovery state: `Conflict` unless the record's generation is
    /// `generation` and its state is `from`.
    async fn advance_recovery(
        &self,
        _task: TaskId,
        _generation: u64,
        _from: &RecoveryState,
        _to: &RecoveryState,
    ) -> StoreResult<()> {
        unsupported()
    }
    /// Reservation holds, the attempt row and counter increments in one
    /// transaction. A second commit for the same `(task, generation)` changes
    /// nothing and returns the stored attempt.
    async fn commit_dispatch_intent(
        &self,
        _attempt: &AttemptRecord,
        _holds: &[ReservationRequest],
        _limits: &BudgetLimits,
        _counters_delta: FailoverDelta,
    ) -> StoreResult<AttemptRecord> {
        unsupported()
    }
    /// Failover and retry counters of a run.
    async fn failover_counters(&self, _run: RunId) -> StoreResult<FailoverCounters> {
        unsupported()
    }
    /// Record usage once per `(attempt, provider_event)`; `false` for a
    /// duplicate.
    async fn record_usage_once(&self, _usage: &UsageRecord, _key: &UsageKey) -> StoreResult<bool> {
        unsupported()
    }
    /// Settle an attempt's reservations once, in one transaction, keyed by
    /// `key` (`provider_event` = `budget::SETTLEMENT_EVENT`). Each step whose
    /// reservation is still `Held` becomes `Consumed` with the step's amount
    /// (plus a `Released` row for any remainder) or `Released` whole; a step
    /// whose reservation is no longer held changes nothing. `estimated` (an
    /// estimate charged for unreported spend) is recorded in the same
    /// transaction. `false`, with nothing changed, when the attempt was
    /// already settled.
    async fn settle_attempt_once(
        &self,
        _key: &UsageKey,
        _steps: &[crate::budget::SettlementStep],
        _estimated: Option<&UsageRecord>,
        _at: Timestamp,
    ) -> StoreResult<bool> {
        unsupported()
    }
    /// Record an intended effect. The same `op` with the same digest returns
    /// the stored record; a different digest is `Conflict`.
    async fn record_effect_intent(&self, _intent: &EffectIntent) -> StoreResult<EffectIntent> {
        unsupported()
    }
    /// CAS an effect's state.
    async fn set_effect_state(
        &self,
        _op: OperationId,
        _from: EffectState,
        _to: EffectState,
    ) -> StoreResult<()> {
        unsupported()
    }
    /// `Dispatched` and `Unknown` effects of a task.
    async fn list_unresolved_effects(&self, _task: TaskId) -> StoreResult<Vec<EffectIntent>> {
        unsupported()
    }
    /// Replace the task's recovery record with `rec` (state, route, tier,
    /// checkpoint, timestamp). A CAS: `Conflict` unless the stored record has
    /// `rec.generation` and state `from`, and `from` may advance to
    /// `rec.state` ([`RecoveryState::can_advance_to`]).
    async fn put_recovery_step(
        &self,
        _rec: &RecoveryRecord,
        _from: &RecoveryState,
    ) -> StoreResult<()> {
        unsupported()
    }
    /// The dispatch intent committed for `(task, generation)`, if any.
    async fn attempt_for(
        &self,
        _task: TaskId,
        _generation: u64,
    ) -> StoreResult<Option<AttemptRecord>> {
        unsupported()
    }
    /// Mark an attempt's worker as launched (idempotent).
    async fn mark_attempt_launched(&self, _attempt: AttemptId) -> StoreResult<()> {
        unsupported()
    }
    /// CAS on [`Run::coordinator_generation`] (spec 7.3, 7.5): `Conflict`
    /// unless it equals `expected`; otherwise bumps it by one and returns the
    /// updated run. Only one lead replacement wins a race.
    async fn bump_coordinator_generation(&self, _run: RunId, _expected: u64) -> StoreResult<Run> {
        unsupported()
    }
    /// Add `minutes` to [`Run::deadline_extension_minutes`] (operator deadline
    /// extension, spec 7.6), saturating at `max_total`. Returns the updated run.
    async fn extend_run_deadline(
        &self,
        _run: RunId,
        _minutes: u32,
        _max_total: u32,
    ) -> StoreResult<Run> {
        unsupported()
    }
    /// Persist that `worker` acknowledged the plan state at coordinator
    /// `generation`. `Conflict` unless the run is still at that generation.
    async fn record_lead_ack(
        &self,
        _run: RunId,
        _worker: WorkerId,
        _generation: u64,
    ) -> StoreResult<Run> {
        unsupported()
    }
    /// Count one reviewer replacement against the reviewed `target`
    /// (`plan:<id>` or `change:<task>@<sha>`; ruling R25), without a dispatch
    /// intent. Atomic with the cap check: `CapacityExceeded` and nothing
    /// counted when the target already has `max_per_target` or the run
    /// `max_per_run` failovers. Returns the counters after the increment.
    async fn record_review_failover(
        &self,
        _run: RunId,
        _target: &str,
        _max_per_target: u32,
        _max_per_run: u32,
    ) -> StoreResult<FailoverCounters> {
        unsupported()
    }
}

/// Maintenance.
#[async_trait]
pub trait StoreMaintenance: Send + Sync {
    /// Write a consistent online backup to `dest` (e.g. `VACUUM INTO`).
    async fn backup_to(&self, dest: &Path) -> StoreResult<()>;
}

fn unsupported<T>() -> StoreResult<T> {
    Err(StoreError::Backend("unsupported by this store".into()))
}
/// The complete store.
pub trait Store:
    RunStore
    + TaskStore
    + WorkerStore
    + MessageStore
    + EventStore
    + PlanStore
    + ApprovalStore
    + BudgetStore
    + ProfileStore
    + ScopeStore
    + KnowledgeStore
    + RuntimeRecordStore
    + StoreMaintenance
{
}

impl<T> Store for T where
    T: RunStore
        + TaskStore
        + WorkerStore
        + MessageStore
        + EventStore
        + PlanStore
        + ApprovalStore
        + BudgetStore
        + ProfileStore
        + ScopeStore
        + KnowledgeStore
        + RuntimeRecordStore
        + StoreMaintenance
{
}
