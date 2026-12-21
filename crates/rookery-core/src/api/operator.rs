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
