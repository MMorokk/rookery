//! Operator API DTOs (`/v1`). One endpoint group per `rookery` command; see
//! `docs/contracts/operator-api.md` for the command → endpoint table.

use serde::{Deserialize, Serialize};

use crate::config::{EffectivePolicy, InferenceBackend};
use crate::domain::approval::Approval;
use crate::domain::budget::{Reservation, UsageRecord};
use crate::domain::catalog::{CandidateEvaluation, RouteDecision, RouteEntry};
use crate::domain::event::Event;
use crate::domain::message::MessageState;
use crate::domain::plan::{Plan, PlanReviewMode, PlanRevision, PlanTask};
use crate::domain::profile::{ObservedIdentity, Profile, VerificationStatus};
use crate::domain::provider::{
    ComplexityBand, HarnessKind, ModelCapability, ProviderKind, RiskLevel,
};
use crate::domain::review::{ClarificationQuestion, Decision, ReviewFinding};
use crate::domain::run::{Run, RunMode, RunState};
use crate::domain::security::{ScopeDocument, SecurityScope};
use crate::domain::task::Task;
use crate::domain::worker::Worker;
use crate::ids::{
    AccountRef, ApprovalId, CommitSha, CorrelationId, IdempotencyKey, LocalModelRef, MessageId,
    PlanId, ProfileName, ProjectId, QuestionId, RevisionNumber, RouteId, RunId, RuntimeLabel,
    ScopeId, TaskId, TeamName, WorkerId,
};
use crate::timestamp::Timestamp;
use crate::traits::adapter::DiscoveredModel;

/// Endpoint paths (Axum 0.8 syntax), relative to the server root.
pub mod paths {
    /// `POST` one-time web UI bootstrap (code in body → HttpOnly session cookie).
    pub const AUTH_BOOTSTRAP: &str = "/v1/auth/bootstrap";
    /// `POST` mint a single-use web bootstrap code. Requires the operator
    /// bearer token (never a session cookie); returns [`super::BootstrapCodeResponse`].
    pub const AUTH_BOOTSTRAP_CODE: &str = "/v1/auth/bootstrap-code";
    /// `GET` daemon status.
    pub const DAEMON_STATUS: &str = "/v1/daemon/status";
    /// `POST` daemon stop.
    pub const DAEMON_STOP: &str = "/v1/daemon/stop";
    /// `GET` daemon-side doctor checks.
    pub const DOCTOR: &str = "/v1/doctor";
    /// `GET` list / `POST` add profiles.
    pub const PROFILES: &str = "/v1/profiles";
    /// `DELETE` remove profile.
    pub const PROFILE: &str = "/v1/profiles/{name}";
    /// `POST` verify profile.
    pub const PROFILE_VERIFY: &str = "/v1/profiles/{name}/verify";
    /// `POST` reauthenticate profile.
    pub const PROFILE_REAUTH: &str = "/v1/profiles/{name}/reauthenticate";
    /// `POST` rename profile.
    pub const PROFILE_RENAME: &str = "/v1/profiles/{name}/rename";
    /// `GET` list / `POST` add local models.
    pub const MODELS: &str = "/v1/models";
    /// `POST` model doctor.
    pub const MODELS_DOCTOR: &str = "/v1/models/doctor";
    /// `GET` list routes (`?purpose=`).
    pub const CATALOG_ROUTES: &str = "/v1/catalog/routes";
    /// `GET` show route.
    pub const CATALOG_ROUTE: &str = "/v1/catalog/routes/{route_id}";
    /// `POST` verify route.
    pub const CATALOG_ROUTE_VERIFY: &str = "/v1/catalog/routes/{route_id}/verify";
    /// `POST` discover models for a profile.
    pub const CATALOG_DISCOVER: &str = "/v1/catalog/discover";
    /// `POST` create scope.
    pub const SCOPES: &str = "/v1/security/scopes";
    /// `GET` show scope (`?revision=`).
    pub const SCOPE: &str = "/v1/security/scopes/{scope_id}";
    /// `POST` approve scope revision.
    pub const SCOPE_APPROVE: &str = "/v1/security/scopes/{scope_id}/approve";
    /// `POST` revoke scope.
    pub const SCOPE_REVOKE: &str = "/v1/security/scopes/{scope_id}/revoke";
    /// `GET` list / `POST` create (or dry-run) runs.
    pub const RUNS: &str = "/v1/runs";
    /// `GET` run status.
    pub const RUN: &str = "/v1/runs/{run_id}";
    /// `GET` run logs (`?agent=&after=&limit=`).
    pub const RUN_LOGS: &str = "/v1/runs/{run_id}/logs";
    /// `POST` pause.
    pub const RUN_PAUSE: &str = "/v1/runs/{run_id}/pause";
    /// `POST` resume.
    pub const RUN_RESUME: &str = "/v1/runs/{run_id}/resume";
    /// `POST` stop.
    pub const RUN_STOP: &str = "/v1/runs/{run_id}/stop";
    /// `POST` cleanup.
    pub const RUN_CLEANUP: &str = "/v1/runs/{run_id}/cleanup";
    /// `GET` usage.
    pub const RUN_USAGE: &str = "/v1/runs/{run_id}/usage";
    /// `GET` decisions.
    pub const RUN_DECISIONS: &str = "/v1/runs/{run_id}/decisions";
    /// `POST` operator message to an agent.
    pub const RUN_AGENT_MESSAGES: &str = "/v1/runs/{run_id}/agents/{agent_id}/messages";
    /// `GET` SSE stream for one agent (attach).
    pub const RUN_AGENT_ATTACH: &str = "/v1/runs/{run_id}/agents/{agent_id}/attach";
    /// `GET` routing explanation.
    pub const RUN_TASK_ROUTING: &str = "/v1/runs/{run_id}/tasks/{task_id}/routing";
    /// `POST` routing simulation (no inference).
    pub const ROUTING_SIMULATE: &str = "/v1/routing/simulate";
    /// `POST` create plan.
    pub const PLANS: &str = "/v1/plans";
    /// `GET` show plan.
    pub const PLAN: &str = "/v1/plans/{plan_id}";
    /// `POST` request review.
    pub const PLAN_REVIEW: &str = "/v1/plans/{plan_id}/review";
    /// `POST` answer question.
    pub const PLAN_ANSWER: &str = "/v1/plans/{plan_id}/questions/{question_id}/answer";
    /// `POST` approve revision.
    pub const PLAN_APPROVE: &str = "/v1/plans/{plan_id}/approve";
    /// `GET` approvals (`?state=&run=`).
    pub const APPROVALS: &str = "/v1/approvals";
    /// `POST` grant/deny.
    pub const APPROVAL_RESOLVE: &str = "/v1/approvals/{approval_id}/resolve";
    /// `GET` SSE event stream (`?run=`; resume with `Last-Event-ID`).
    pub const EVENTS: &str = "/v1/events";
    /// `GET` health of every configured route (cooldowns, caps, proxy
    /// compatibility).
    pub const ROUTES_HEALTH: &str = "/v1/routes/health";
    /// `GET` account pools from machine config (never credentials).
    pub const POOLS: &str = "/v1/pools";
    /// `GET` recovery state of a run's tasks.
    pub const RUN_RECOVERY: &str = "/v1/runs/{run_id}/recovery";
    /// `POST` operator resume of a parked recovery.
    pub const RUN_TASK_RECOVERY_RESUME: &str = "/v1/runs/{run_id}/tasks/{task_id}/recovery/resume";
    /// `POST` synthetic recovery simulation (no adapter launch).
    pub const RECOVERY_SIMULATE: &str = "/v1/recovery/simulate";
    /// `POST` operator lead replacement.
    pub const RUN_LEAD_REPLACE: &str = "/v1/runs/{run_id}/lead/replace";
    /// `POST` operator code-reviewer replacement.
    pub const RUN_TASK_REVIEWER_REPLACE: &str =
        "/v1/runs/{run_id}/tasks/{task_id}/reviewer/replace";
    /// `POST` operator plan-reviewer replacement.
    pub const PLAN_REVIEWER_REPLACE: &str = "/v1/plans/{plan_id}/reviewer/replace";
    /// `POST` operator waiver of one acceptance criterion.
    pub const TASK_CRITERION_WAIVE: &str = "/v1/tasks/{task_id}/criteria/{criterion_id}/waive";
    /// `POST` operator re-check of a task's criteria.
    pub const TASK_CRITERIA_RECHECK: &str = "/v1/tasks/{task_id}/criteria/recheck";
    /// `POST` operator resume of a parked task.
    pub const TASK_RESUME: &str = "/v1/tasks/{task_id}/resume";
}

// ---- auth / daemon ---------------------------------------------------------

/// Lifetime of a web bootstrap code, in seconds.
pub const BOOTSTRAP_CODE_TTL_SECS: u64 = 60;

/// Response of `POST /v1/auth/bootstrap-code` (operator token required).
/// The code is single-use, expires at `expires_at` (at most
/// [`BOOTSTRAP_CODE_TTL_SECS`] after issue), is registered with the redactor,
/// and is only ever sent in request/response bodies, never in a URL. Its
/// `Debug` output hides the code.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapCodeResponse {
    /// Single-use code to post to `/v1/auth/bootstrap`.
    pub code: String,
    /// Expiry.
    pub expires_at: Timestamp,
}

impl std::fmt::Debug for BootstrapCodeResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootstrapCodeResponse")
            .field("code", &crate::redact::REDACTED)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// One-time bootstrap exchange for the web UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapRequest {
    /// Single-use code shown by `rookery dashboard --web` (not the operator token).
    pub code: String,
}

/// Daemon status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatus {
    /// rookery version.
    pub version: String,
    /// API version.
    pub api_version: String,
    /// Daemon PID.
    pub pid: u32,
    /// Start time.
    pub started_at: Timestamp,
    /// Bound loopback address.
    pub bind: String,
    /// Runs not in a terminal state.
    pub active_runs: u32,
    /// Live workers.
    pub active_workers: u32,
}

/// How to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopMode {
    /// Checkpoint workers and keep runs resumable (`Interrupted`).
    Checkpoint,
    /// Terminate active workers (patches preserved) and cancel runs.
    StopWorkers,
}

/// `POST /v1/daemon/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStopRequest {
    /// Mode.
    pub mode: StopMode,
}

/// Effect of a stop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopReport {
    /// Workers checkpointed.
    pub checkpointed: u32,
    /// Workers terminated (process trees confirmed gone).
    pub terminated: u32,
    /// Explanation of the effect.
    pub message: String,
}

/// Doctor check status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    /// Passed.
    Ok,
    /// Works with caveats.
    Warn,
    /// Failed.
    Fail,
    /// Not applicable / not run.
    Skipped,
}

/// One diagnostic check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorCheck {
    /// Check name, e.g. `tool.codex.version`.
    pub name: String,
    /// Status.
    pub status: CheckStatus,
    /// Redacted detail.
    pub detail: String,
    /// Suggested fix.
    pub remedy: Option<String>,
}

/// Doctor report (`rookery doctor`, `models doctor`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorReport {
    /// Checks.
    pub checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    /// True if no check failed.
    pub fn passed(&self) -> bool {
        self.checks.iter().all(|c| c.status != CheckStatus::Fail)
    }
}

// ---- profiles / models / catalog ------------------------------------------

/// `POST /v1/profiles` (`profiles add`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddProfileRequest {
    /// Name.
    pub name: ProfileName,
    /// Provider.
    pub provider: ProviderKind,
    /// Harness (default per provider).
    pub harness: Option<HarnessKind>,
    /// Runtime label.
    pub runtime: Option<RuntimeLabel>,
    /// Account reference (cloud).
    pub account_ref: Option<AccountRef>,
    /// Local model (local).
    pub model_ref: Option<LocalModelRef>,
}

/// Profile list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileList {
    /// Profiles (metadata only).
    pub profiles: Vec<Profile>,
}

/// `POST /v1/profiles/{name}/verify` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyProfileResponse {
    /// Profile.
    pub profile: ProfileName,
    /// New verification status.
    pub status: VerificationStatus,
    /// Observed identity.
    pub identity: Option<ObservedIdentity>,
}

/// `POST /v1/profiles/{name}/reauthenticate` response: the native login is
/// run by the user in the profile's runtime; the daemon never handles it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReauthenticateResponse {
    /// Profile.
    pub profile: ProfileName,
    /// Command (argument array) to run in the profile's runtime.
    pub command: Vec<String>,
    /// Explanation.
    pub instructions: String,
}

/// `POST /v1/profiles/{name}/rename`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameProfileRequest {
    /// New name.
    pub new_name: ProfileName,
}

/// Local model summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalModelView {
    /// Key.
    pub name: LocalModelRef,
    /// Profiles bound to it.
    pub profiles: Vec<ProfileName>,
    /// Backend.
    pub backend: InferenceBackend,
    /// Backend model tag.
    pub model: String,
    /// Endpoint (private).
    pub endpoint: String,
    /// Concurrent slots.
    pub max_concurrent: u32,
    /// Context limit.
    pub max_context_tokens: u32,
    /// Capabilities.
    pub capabilities: Vec<ModelCapability>,
}

/// `GET /v1/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelList {
    /// Models.
    pub models: Vec<LocalModelView>,
}

/// `POST /v1/models` (`models add`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddModelRequest {
    /// Profile to attach to.
    pub profile: ProfileName,
    /// Backend.
    pub backend: InferenceBackend,
    /// Backend model tag.
    pub model: String,
}

/// `POST /v1/models/doctor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelDoctorRequest {
    /// Profile.
    pub profile: ProfileName,
}

/// `GET /v1/catalog/routes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteList {
    /// Routes.
    pub routes: Vec<RouteEntry>,
}

/// `POST /v1/catalog/routes/{route_id}/verify` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyRouteResponse {
    /// Route.
    pub route: RouteId,
    /// New status.
    pub status: VerificationStatus,
}

/// `POST /v1/catalog/discover`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverRequest {
    /// Profile.
    pub profile: ProfileName,
}

/// Discovery result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverResponse {
    /// Profile.
    pub profile: ProfileName,
    /// Models with access status.
    pub models: Vec<DiscoveredModel>,
}

// ---- security --------------------------------------------------------------

/// `POST /v1/security/scopes` (CLI parses `--file` TOML into the document).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateScopeRequest {
    /// Document.
    pub document: ScopeDocument,
    /// Create a new revision of this scope instead of a new scope.
    pub revise: Option<ScopeId>,
}

/// Approve an exact scope revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApproveScopeRequest {
    /// Revision.
    pub revision: RevisionNumber,
}

/// Scope with its approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeView {
    /// Scope revision.
    pub scope: SecurityScope,
    /// Approval, if any.
    pub approval: Option<Approval>,
}

// ---- runs ------------------------------------------------------------------

/// `POST /v1/runs` (`rookery run ...`). `--goal-file` is read by the CLI into `goal`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateRunRequest {
    /// Project.
    pub project: ProjectId,
    /// Team (or a single profile via `profile`).
    pub team: Option<TeamName>,
    /// Single-profile run (`--profile`).
    pub profile: Option<ProfileName>,
    /// Goal text.
    pub goal: Option<String>,
    /// Approved plan to execute.
    pub plan_id: Option<PlanId>,
    /// Mode.
    #[serde(default)]
    pub mode: RunMode,
    /// Scope (cybersecurity).
    pub scope: Option<ScopeId>,
    /// Plan-review override (cannot weaken trusted policy).
    pub plan_review: Option<PlanReviewMode>,
    /// Validate only; no inference, no worker tools.
    #[serde(default)]
    pub dry_run: bool,
}

/// One role in a dry-run report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DryRunRole {
    /// Role.
    pub role: String,
    /// Profile (fixed roles).
    pub profile: Option<ProfileName>,
    /// Provider.
    pub provider: Option<ProviderKind>,
    /// Harness.
    pub harness: Option<HarnessKind>,
    /// Runtime label.
    pub runtime: Option<RuntimeLabel>,
    /// Route or candidates.
    pub routes: Vec<RouteId>,
}

/// Dry-run report (no secrets).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DryRunReport {
    /// Effective policy.
    pub policy: EffectivePolicy,
    /// Roles.
    pub roles: Vec<DryRunRole>,
    /// Base commit that would be used.
    pub base_commit: Option<CommitSha>,
    /// Target repository path.
    pub repository: Option<String>,
    /// Warnings (unverified routes, missing bindings, ...).
    pub warnings: Vec<String>,
    /// Projected usage range (spec 8.1), computed locally with no
    /// inference, discovery or probing. Absent from older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preflight: Option<crate::budget::Preflight>,
    /// Headroom of each fixed role's account against its operator cap
    /// (`effective_cap()`), in basis points. Absent from older daemons.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headroom: Vec<AccountHeadroom>,
}

/// `POST /v1/runs` response.
// A one-shot response: boxing `Run` would change the public API for no gain.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CreateRunResponse {
    /// Run created.
    Created {
        /// Run.
        run: Run,
    },
    /// Dry run.
    DryRun {
        /// Report.
        report: Box<DryRunReport>,
    },
}

/// `GET /v1/runs` query.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunListQuery {
    /// Project filter.
    pub project: Option<ProjectId>,
    /// State filter.
    pub state: Option<RunState>,
    /// Limit.
    pub limit: Option<u32>,
}

/// `GET /v1/runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunList {
    /// Runs.
    pub runs: Vec<Run>,
}

/// `GET /v1/runs/{run_id}` (`rookery status`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunStatus {
    /// Run.
    pub run: Run,
    /// Tasks.
    pub tasks: Vec<Task>,
    /// Workers.
    pub workers: Vec<Worker>,
    /// Pending approvals.
    pub pending_approvals: Vec<Approval>,
    /// Unanswered questions.
    pub open_questions: Vec<ClarificationQuestion>,
}

/// `GET /v1/runs/{run_id}/logs` query.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsQuery {
    /// Only this agent.
    pub agent: Option<WorkerId>,
    /// Events after this sequence.
    pub after: Option<u64>,
    /// Limit.
    pub limit: Option<u32>,
}

/// Log page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsResponse {
    /// Redacted events.
    pub events: Vec<Event>,
    /// Cursor for the next call.
    pub next_after: u64,
}

/// `POST /v1/runs/{run_id}/agents/{agent_id}/messages` (`rookery message`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorMessageRequest {
    /// Body.
    pub body: String,
    /// Correlation.
    pub correlation_id: Option<CorrelationId>,
    /// Idempotency key (CLI generates one per invocation).
    pub idempotency_key: Option<IdempotencyKey>,
}

/// Message accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageAccepted {
    /// Message.
    pub message_id: MessageId,
    /// State (queued, never "read").
    pub state: MessageState,
    /// False if the idempotency key matched an existing message.
    pub inserted: bool,
}

/// `POST /v1/runs/{run_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopRunRequest {
    /// Mode.
    pub mode: StopMode,
}

/// Pause/resume/stop response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunControlResponse {
    /// Run after the operation.
    pub run: Run,
    /// Explanation.
    pub message: String,
}

/// `POST /v1/runs/{run_id}/cleanup` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupResponse {
    /// Workspaces removed.
    pub removed: u32,
    /// Workspaces kept (unpreserved changes).
    pub refused: u32,
    /// Preserved patches.
    pub preserved_patches: Vec<String>,
}

/// `GET /v1/runs/{run_id}/usage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunUsage {
    /// Run.
    pub run_id: RunId,
    /// Usage records (unknown values stay null).
    pub records: Vec<UsageRecord>,
    /// Reservations.
    pub reservations: Vec<Reservation>,
    /// Grouping of `breakdown` (`?by=`); absent without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<UsageGrouping>,
    /// Totals per group (`?by=`); empty without one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub breakdown: Vec<UsageBreakdownRow>,
}

/// `GET /v1/runs/{run_id}/decisions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionList {
    /// Decisions.
    pub decisions: Vec<Decision>,
}

// ---- routing ---------------------------------------------------------------

/// `POST /v1/routing/simulate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulateRoutingRequest {
    /// Project.
    pub project: ProjectId,
    /// Team.
    pub team: TeamName,
    /// Goal (classified as one task when `tasks` is empty).
    pub goal: String,
    /// Explicit sanitized tasks to route.
    #[serde(default)]
    pub tasks: Vec<PlanTask>,
}

/// One simulated routing outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulatedRoute {
    /// Task title.
    pub task: String,
    /// Classified complexity.
    pub complexity: ComplexityBand,
    /// Classified risk.
    pub risk: RiskLevel,
    /// Selected route (None: blocked).
    pub selected: Option<RouteId>,
    /// Explanation.
    pub reason: String,
    /// Candidates.
    pub candidates: Vec<CandidateEvaluation>,
}

/// Simulation response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulateRoutingResponse {
    /// Results per task.
    pub results: Vec<SimulatedRoute>,
}

/// `GET /v1/runs/{run_id}/tasks/{task_id}/routing` (`routing explain`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingExplanation {
    /// Task.
    pub task_id: TaskId,
    /// Decisions, oldest first (escalations visible).
    pub decisions: Vec<RouteDecision>,
}

// ---- plans -----------------------------------------------------------------

/// `POST /v1/plans` (`plan create`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatePlanRequest {
    /// Project.
    pub project: ProjectId,
    /// Team.
    pub team: TeamName,
    /// Goal.
    pub goal: String,
    /// User constraints.
    #[serde(default)]
    pub constraints: Vec<String>,
    /// Plan-review override.
    pub plan_review: Option<PlanReviewMode>,
}

/// `GET /v1/plans/{plan_id}` (`plan show`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanView {
    /// Plan.
    pub plan: Plan,
    /// Revisions, ascending.
    pub revisions: Vec<PlanRevision>,
    /// Findings.
    pub findings: Vec<ReviewFinding>,
    /// Questions.
    pub questions: Vec<ClarificationQuestion>,
    /// Decisions.
    pub decisions: Vec<Decision>,
    /// Approvals.
    pub approvals: Vec<Approval>,
    /// Whether writers are blocked and why.
    pub blocked_reason: Option<String>,
}

/// `POST /v1/plans/{plan_id}/questions/{question_id}/answer`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerQuestionRequest {
    /// Answer text.
    pub answer: String,
}

/// Answer accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerQuestionResponse {
    /// Question.
    pub question_id: QuestionId,
    /// Updated question.
    pub question: ClarificationQuestion,
}

/// `POST /v1/plans/{plan_id}/approve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovePlanRequest {
    /// Exact revision.
    pub revision: RevisionNumber,
}

// ---- approvals -------------------------------------------------------------

/// Grant or deny.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalDecision {
    /// Grant.
    Grant,
    /// Deny.
    Deny,
}

/// `POST /v1/approvals/{approval_id}/resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveApprovalRequest {
    /// Decision.
    pub decision: ApprovalDecision,
    /// Reason.
    pub reason: Option<String>,
}

/// Approval list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalList {
    /// Approvals.
    pub approvals: Vec<Approval>,
}

/// Approval created/updated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalView {
    /// ID.
    pub approval_id: ApprovalId,
    /// Approval.
    pub approval: Approval,
}

// ---- events ----------------------------------------------------------------

/// `GET /v1/events` query. The SSE `id:` field carries `Event::sequence`;
/// clients resume with the `Last-Event-ID` header.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventStreamQuery {
    /// Only this run.
    pub run: Option<RunId>,
}

// ---- resilience operator surfaces (Task 12) -------------------------------

/// How a reset or wake time is known. A time the daemon predicts is
/// "estimated"; a missing one is "unknown" (never a guessed time).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResetLabel {
    /// Reported by the provider (header or body).
    Provider,
    /// Predicted by the daemon (e.g. its minimum cooldown).
    Estimated,
    /// Not known.
    Unknown,
}

impl ResetLabel {
    /// Label for a reset time `until` reported with `source`: a provider
    /// time is `Provider`; a time the daemon computed (backoff, cooldown
    /// floor) is `Estimated`; no time is `Unknown`.
    pub fn of(until: Option<Timestamp>, source: crate::resilience::ResetSource) -> Self {
        match (until, source) {
            (None, _) => Self::Unknown,
            (Some(_), crate::resilience::ResetSource::Unknown) => Self::Estimated,
            (Some(_), _) => Self::Provider,
        }
    }

    /// Label for a bucket's reset. An exhausted bucket whose reset the
    /// provider did not report has an unknown reset: its `until` is only
    /// the daemon's next capacity check, never a predicted reset.
    pub fn for_bucket(
        state: crate::resilience::BucketState,
        until: Option<Timestamp>,
        source: crate::resilience::ResetSource,
    ) -> Self {
        if state == crate::resilience::BucketState::Exhausted
            && source == crate::resilience::ResetSource::Unknown
        {
            return Self::Unknown;
        }
        Self::of(until, source)
    }

    /// Human text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::Estimated => "estimated",
            Self::Unknown => "unknown",
        }
    }
}

/// Account-proxy (tier 1) compatibility of a harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyCompatState {
    /// Verified live: in-session switching may be used.
    Verified,
    /// Not verified live: in-session switching is off.
    Unverified,
    /// Cannot use the proxy.
    Incompatible,
}

/// A harness's proxy compatibility and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyCompatView {
    /// State.
    pub state: ProxyCompatState,
    /// Why (fixed daemon text).
    pub reason: String,
}

/// Health of one configured route (`GET /v1/routes/health`). Fractions are
/// basis points (10000 = the whole quota window).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteHealth {
    /// Route.
    pub route: RouteId,
    /// Profile it is bound to.
    pub profile: ProfileName,
    /// Provider.
    pub provider: Option<ProviderKind>,
    /// Harness.
    pub harness: Option<HarnessKind>,
    /// Account label (a reference, never a credential).
    pub account: Option<AccountRef>,
    /// Model.
    pub model: Option<String>,
    /// Billing.
    pub billing: crate::domain::provider::BillingMode,
    /// Bucket state.
    pub state: crate::resilience::BucketState,
    /// End of the cooldown, if known.
    pub until: Option<Timestamp>,
    /// How `until` is known.
    pub reset: ResetLabel,
    /// Redacted evidence of the last incident.
    pub evidence: Option<String>,
    /// Operator cap (`effective_cap()`), when one is configured.
    pub cap_bp: Option<u32>,
    /// Last reported usage of the account in the current window.
    pub used_bp: Option<u32>,
    /// Capped, usage unknown and `allow_unknown_usage` on: the cap is not
    /// enforced.
    pub unenforced: bool,
    /// Capped, usage unknown and `allow_unknown_usage` off: the route is
    /// not used.
    pub cap_unenforceable: bool,
    /// Pool the profile belongs to.
    pub pool: Option<crate::ids::PoolName>,
    /// Account-proxy compatibility of the harness.
    pub proxy: Option<ProxyCompatView>,
}

/// `GET /v1/routes/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutesHealth {
    /// Routes, by ID.
    pub routes: Vec<RouteHealth>,
}

/// One member of a pool (`GET /v1/pools`). Never a credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolMemberView {
    /// Profile.
    pub profile: ProfileName,
    /// Priority (0 = first).
    pub priority: u32,
    /// Harness.
    pub harness: Option<HarnessKind>,
    /// Account label.
    pub account: Option<AccountRef>,
    /// Operator cap.
    pub cap_bp: Option<u32>,
    /// Usage fraction at which the pool leaves this member.
    pub switch_point_bp: Option<u32>,
    /// Last reported usage.
    pub used_bp: Option<u32>,
    /// Bucket state.
    pub state: crate::resilience::BucketState,
    /// End of the cooldown, if known.
    pub until: Option<Timestamp>,
    /// How `until` is known.
    pub reset: ResetLabel,
    /// Account-proxy compatibility of the member's harness.
    pub proxy: Option<ProxyCompatView>,
}

/// One account pool, from machine config only (read-only everywhere).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolView {
    /// Name.
    pub name: crate::ids::PoolName,
    /// Provider.
    pub provider: ProviderKind,
    /// Switch threshold.
    pub switch_threshold_bp: u32,
    /// In-session switching requested by config.
    pub in_session: bool,
    /// Terms acknowledged by the operator.
    pub terms_acknowledged: bool,
    /// Whether tier 1 (in-session switching through the account proxy) is
    /// active for this pool.
    pub tier1_active: bool,
    /// Why tier 1 is or is not active.
    pub tier1_reason: String,
    /// Members in priority order.
    pub members: Vec<PoolMemberView>,
}

/// `GET /v1/pools`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolList {
    /// Pools, by name.
    pub pools: Vec<PoolView>,
}

/// Operator-facing summary of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunHealthSummary {
    /// Nothing is recovering or waiting.
    Healthy,
    /// Work recovered or is recovering onto other routes.
    Degraded,
    /// Remaining work waits for capacity or dependencies.
    BlockedOnDependencies,
    /// An operator decision is needed.
    WaitingUser,
    /// The run finished.
    Completed,
}

impl RunHealthSummary {
    /// Human text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::BlockedOnDependencies => "blocked-on-dependencies",
            Self::WaitingUser => "waiting-user",
            Self::Completed => "completed",
        }
    }
}

/// One task's recovery (`GET /v1/runs/{run_id}/recovery`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryView {
    /// Task.
    pub task_id: TaskId,
    /// Task title (redacted).
    pub title: String,
    /// Task state.
    pub task_state: crate::domain::task::TaskState,
    /// Fence generation.
    pub generation: u64,
    /// Recovery step.
    pub state: crate::resilience::RecoveryState,
    /// Route that failed.
    pub from_route: RouteId,
    /// Replacement route.
    pub to_route: Option<RouteId>,
    /// Switch tier.
    pub tier: crate::resilience::SwitchTier,
    /// Failure class of the incident.
    pub incident: crate::traits::adapter::FailureClass,
    /// Redacted evidence.
    pub evidence: String,
    /// When the recovery looks again, if known.
    pub wake_at: Option<Timestamp>,
    /// How `wake_at` is known.
    pub wake: ResetLabel,
    /// What blocks it, for people.
    pub blocked_reason: Option<String>,
    /// Whether `recovery resume` applies.
    pub resumable: bool,
}

/// A task whose review waits for a reviewer (`Waiting { Review }`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewWaitView {
    /// Task.
    pub task_id: TaskId,
    /// Submitted commit under review.
    pub commit: Option<CommitSha>,
    /// Why.
    pub reason: String,
}

/// `GET /v1/runs/{run_id}/recovery`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecovery {
    /// Run.
    pub run_id: RunId,
    /// Summary.
    pub summary: RunHealthSummary,
    /// Run deadline (start + `max_minutes` + operator extension).
    pub deadline: Option<Timestamp>,
    /// Recoveries, by task.
    pub recoveries: Vec<RecoveryView>,
    /// Reviews waiting for a reviewer.
    pub review_waits: Vec<ReviewWaitView>,
    /// Failovers counted in the run.
    pub failovers: u32,
    /// Coordinator generation (pass it to `recovery replace-lead`).
    pub coordinator_generation: u64,
}

/// `POST /v1/runs/{run_id}/tasks/{task_id}/recovery/resume`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRecoveryRequest {
    /// Minutes to add to the run deadline before resuming (needed when the
    /// deadline passed).
    #[serde(default)]
    pub extend_minutes: Option<u32>,
    /// Continue on the task's original worktree without capturing a
    /// checkpoint (a refused capture's true positive; ADR 0018).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub continue_in_place: bool,
    /// Relaunch fresh from the run's base: the parked work is not carried
    /// over. The task's saved checkpoint, if any, is deleted (irreversibly,
    /// once the re-entry succeeds); the worktree stays on disk.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub discard_work: bool,
}

/// Outcome of an operator recovery action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RecoveryActionOutcome {
    /// A replacement was launched.
    Resumed {
        /// Route.
        route: RouteId,
        /// Tier.
        tier: crate::resilience::SwitchTier,
        /// Worker.
        worker: WorkerId,
    },
    /// Parked again.
    Waiting {
        /// Wake time, if known.
        wake_at: Option<Timestamp>,
        /// Reason.
        reason: crate::resilience::RecoveryWait,
    },
    /// Quarantined again.
    NeedsReview {
        /// Why.
        reason: String,
    },
    /// Nothing to recover (task finished or canceled).
    Abandoned,
    /// Another handler owns it; nothing was done.
    Superseded,
    /// Started in the background (a lead handover waits for the new
    /// lead's acknowledgement); follow it with `recovery status`.
    Started,
}

/// Response of an operator recovery action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryActionResponse {
    /// Outcome.
    pub outcome: RecoveryActionOutcome,
    /// Explanation.
    pub message: String,
}

/// `POST /v1/runs/{run_id}/lead/replace`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceLeadRequest {
    /// The coordinator generation the operator saw (compare-and-set).
    pub expected_generation: u64,
}

/// `POST /v1/runs/{run_id}/tasks/{task_id}/reviewer/replace`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceReviewerRequest {
    /// The submitted commit under review (default: the latest submission).
    #[serde(default)]
    pub commit: Option<CommitSha>,
}

/// `POST /v1/plans/{plan_id}/reviewer/replace`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplacePlanReviewerRequest {
    /// The plan revision under review.
    pub revision: RevisionNumber,
}

/// Synthetic recovery fixtures (`rookery recovery simulate --fixture`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SimulationFixture {
    /// Each route's bucket exhausted in turn.
    QuotaExhaustion,
    /// As above, with the metered budget spent.
    QuotaAndBudget,
    /// The efficiency quality baseline (run by the CLI, ruling R7).
    QualityBaseline,
}

/// `POST /v1/recovery/simulate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulateRecoveryRequest {
    /// Fixture.
    pub fixture: SimulationFixture,
    /// Project.
    pub project: ProjectId,
    /// Team.
    pub team: TeamName,
}

/// One simulated failover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulatedFailover {
    /// Route whose bucket is treated as exhausted.
    pub exhausted: RouteId,
    /// Replacement, if any.
    pub selected: Option<RouteId>,
    /// Tier.
    pub tier: crate::resilience::SwitchTier,
    /// Explanation.
    pub reason: String,
}

/// Simulation response. Nothing is launched, reserved or recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulateRecoveryResponse {
    /// Fixture.
    pub fixture: SimulationFixture,
    /// One entry per candidate route of the task role.
    pub steps: Vec<SimulatedFailover>,
    /// Adapter launches made by the simulation (always 0).
    pub adapter_launches: u32,
}

/// Grouping of `GET /v1/runs/{run_id}/usage?by=`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageGrouping {
    /// By task.
    Task,
    /// By route.
    Route,
    /// By phase (planning, plan review, execution, review).
    Phase,
    /// By account (pool members separately).
    Account,
}

/// `GET /v1/runs/{run_id}/usage` query.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageQuery {
    /// Grouping.
    #[serde(default)]
    pub by: Option<UsageGrouping>,
}

/// Totals of one group. A sum is `None` when no record of the group knew
/// it; `incomplete` marks a group where some did not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageBreakdownRow {
    /// Group key (task ID, route, phase or account label).
    pub key: String,
    /// Profile, for an account group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<ProfileName>,
    /// Pool of the account, if pooled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<crate::ids::PoolName>,
    /// Records.
    pub records: u32,
    /// Input tokens.
    pub input_tokens: Option<u64>,
    /// Output tokens.
    pub output_tokens: Option<u64>,
    /// Spend in USD micros.
    pub cost_usd_micros: Option<u64>,
    /// Account quota growth in basis points (account proxy).
    pub account_quota_bp: Option<u64>,
    /// Some records lacked a value.
    pub incomplete: bool,
}

/// Account headroom against the operator cap, in basis points.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountHeadroom {
    /// Role.
    pub role: String,
    /// Profile.
    pub profile: ProfileName,
    /// Operator cap (`effective_cap()`; 10000 when uncapped).
    pub cap_bp: u32,
    /// Last reported usage.
    pub used_bp: Option<u32>,
    /// `cap − used`; `None` when usage is unknown.
    pub headroom_bp: Option<i64>,
}

/// `POST /v1/runs/{run_id}/tasks/{task_id}/criteria/{criterion_id}/waive`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaiveCriterionRequest {
    /// Why the operator waives it (required, recorded).
    pub reason: String,
}

/// Response of a criteria or task operator action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskActionResponse {
    /// Task after the action.
    pub task: Task,
    /// Explanation.
    pub message: String,
}

/// Fraction (0..=1, finite) as basis points; `None` otherwise.
pub fn fraction_bp(f: f64) -> Option<u32> {
    (f.is_finite() && (0.0..=1.0).contains(&f)).then(|| (f * 10_000.0).round() as u32)
}
