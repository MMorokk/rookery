// Exact TypeScript mirrors of rookery_core::api::operator & domain types
// (see crates/rookery-core/src/api/operator.rs and docs/contracts/operator-api.md).

export type Timestamp = string;
export type ContentDigest = string;

export type ProviderKind = "claude" | "codex" | "google" | "local";
export type HarnessKind = "claude-code" | "codex" | "antigravity" | "qwen-code" | "opencode";
export type BillingMode = "subscription" | "api" | "local";
export type DataPolicy = "hybrid" | "local-only";
export type InferenceBackend = "ollama" | "llama-cpp" | "vllm";

export type ModelCapability =
  | "read"
  | "edit"
  | "review"
  | "message"
  | "mcp_tools"
  | "images"
  | "reasoning"
  | "session_resume"
  | "structured_output"
  | "coordinate";

export type QualityTier = "economy" | "standard" | "premium";
export type ComplexityBand = "simple" | "moderate" | "complex" | "critical";
export type RiskLevel = "low" | "medium" | "high" | "critical";

export type Actor = { type: "operator" } | { type: "daemon" } | { type: "worker"; id: string };

export type ErrorCode =
  | "bad_request"
  | "unauthorized"
  | "forbidden"
  | "not_found"
  | "conflict"
  | "invalid_config"
  | "approval_required"
  | "payload_too_large"
  | "rate_limited"
  | "dependency_unavailable"
  | "internal";

export interface ApiErrorBody {
  code: ErrorCode;
  message: string;
  details?: unknown;
}

export interface Ack {
  ok: boolean;
}

// ---- Daemon & Diagnostics --------------------------------------------------

export interface DaemonStatus {
  version: string;
  api_version: string;
  pid: number;
  started_at: Timestamp;
  bind: string;
  active_runs: number;
  active_workers: number;
}

export type StopMode = "checkpoint" | "stop_workers";

export interface StopRunRequest {
  mode: StopMode;
}

export interface BootstrapRequest {
  code: string;
}

export type CheckStatus = "ok" | "warn" | "fail" | "skipped";

export interface DoctorCheck {
  name: string;
  status: CheckStatus;
  detail: string;
  remedy: string | null;
}

export interface DoctorReport {
  checks: DoctorCheck[];
}

// ---- Runs ------------------------------------------------------------------

export type RunMode = "standard" | "cybersecurity";
export type PlanReviewMode = "off" | "on" | "auto";

export type RunState =
  | "pending"
  | "planning"
  | "running"
  | "paused"
  | "stopping"
  | "interrupted"
  | "completed"
  | "failed"
  | "canceled";

export interface ScopeRef {
  scope_id: string;
  revision: number;
}

export interface Run {
  id: string;
  project: string;
  team: string;
  mode: RunMode;
  goal: string | null;
  plan_id: string | null;
  plan_review: PlanReviewMode;
  scope: ScopeRef | null;
  base_commit: string | null;
  state: RunState;
  created_at: Timestamp;
  updated_at: Timestamp;
}

export interface RunList {
  runs: Run[];
}

export interface RunControlResponse {
  run: Run;
  message: string;
}

export interface CleanupResponse {
  removed: number;
  refused: number;
  preserved_patches: string[];
}

// ---- Tasks -----------------------------------------------------------------

export type WaitReason =
  "peer" | "local_compute" | "budget" | "quota" | "clarification" | "approval";

export type TaskState =
  | { state: "queued" }
  | { state: "assigned" }
  | { state: "running" }
  | { state: "waiting"; reason: WaitReason }
  | { state: "pending_review" }
  | { state: "complete" }
  | { state: "failed" }
  | { state: "canceled" };

export interface Task {
  id: string;
  run_id: string;
  plan_task: string | null;
  title: string;
  description: string;
  acceptance: string[];
  complexity: ComplexityBand;
  risk: RiskLevel;
  family: string | null;
  required_capabilities: ModelCapability[];
  depends_on: string[];
  state: TaskState;
  assigned_worker: string | null;
  route: string | null;
  attempts: number;
  escalations: number;
  created_at: Timestamp;
  updated_at: Timestamp;
}

// ---- Workers & Profiles ----------------------------------------------------

export type RoleKind = "coordinator" | "developer" | "test-author" | "reviewer" | "plan-reviewer";

export type WorkerState =
  "starting" | "idle" | "busy" | "paused" | "stopping" | "exited" | "failed" | "lost";

export type VerificationStatus =
  | { state: "unverified" }
  | { state: "verified"; at: Timestamp; evidence: string }
  | { state: "failed"; at: Timestamp; reason: string }
  | { state: "stale"; since: Timestamp };

export interface ObservedIdentity {
  account_label: string | null;
  model: string | null;
  billing_mode: BillingMode | null;
  observed_at: Timestamp;
}

export interface Worker {
  id: string;
  run_id: string;
  role: string;
  role_kind: RoleKind;
  profile: string;
  route: string | null;
  provider: ProviderKind;
  harness: HarnessKind;
  task_id: string | null;
  state: WorkerState;
  session_id: string | null;
  workspace: string | null;
  process: string | null;
  restarts: number;
  observed_identity: ObservedIdentity | null;
  last_activity: Timestamp | null;
  created_at: Timestamp;
  updated_at: Timestamp;
}

export interface Profile {
  name: string;
  provider: ProviderKind;
  harness: HarnessKind;
  runtime: string;
  account_ref: string | null;
  local_model: string | null;
  default_route: string | null;
  verification: VerificationStatus;
  observed_identity: ObservedIdentity | null;
  created_at: Timestamp;
  updated_at: Timestamp;
}

export interface ProfileList {
  profiles: Profile[];
}

export interface VerifyProfileResponse {
  profile: string;
  status: VerificationStatus;
  identity: ObservedIdentity | null;
}

export interface LocalModelView {
  name: string;
  profiles: string[];
  backend: InferenceBackend;
  model: string;
  endpoint: string;
  max_concurrent: number;
  max_context_tokens: number;
  capabilities: ModelCapability[];
}

export interface ModelList {
  models: LocalModelView[];
}

// ---- Catalog, Routing & Usage ----------------------------------------------

export type ModelSelector =
  { kind: "provider"; model_id: string } | { kind: "local"; model_ref: string };

export interface ApiPrice {
  currency: string;
  input_micros_per_mtok: number;
  output_micros_per_mtok: number;
  as_of: string;
  provenance: string;
}

export interface QuotaStatus {
  remaining: number | null;
  unit: string;
  resets_at: Timestamp | null;
  reported_at: Timestamp;
}

export interface LocalComputeCost {
  est_seconds_per_turn: number | null;
  est_watts: number | null;
}

export interface CostInfo {
  api_price: ApiPrice | null;
  quota: QuotaStatus | null;
  local_compute: LocalComputeCost | null;
  relative_cost: number | null;
}

export interface MeasuredQuality {
  success_permille: number;
  tool_reliability_permille: number;
  samples: number;
  last_validated: Timestamp;
}

export interface RouteEntry {
  id: string;
  profile: string;
  provider: ProviderKind;
  harness: HarnessKind;
  model: ModelSelector;
  tier: QualityTier;
  task_family_tiers: Record<string, QualityTier>;
  billing_mode: BillingMode;
  capabilities: ModelCapability[];
  context_limit: number | null;
  cost: CostInfo;
  measured: MeasuredQuality | null;
  verification: VerificationStatus;
  allowed_projects: string[];
  local_inference_only: boolean;
}

export interface RouteList {
  routes: RouteEntry[];
}

export interface VerifyRouteResponse {
  route: string;
  status: VerificationStatus;
}

export interface Money {
  currency: string;
  micros: number;
}

export type Provenance = "estimated" | "reported" | "reconciled";

export interface CandidateEvaluation {
  route: string;
  tier: QualityTier;
  eligible: boolean;
  rejected_reason: string | null;
  estimated_cost: Money | null;
  relative_cost: number | null;
}

export interface RouteDecision {
  run_id: string;
  task_id: string;
  policy_version: ContentDigest;
  selected: string | null;
  reason: string;
  candidates: CandidateEvaluation[];
  escalated_from: string | null;
  pinned: boolean;
  decided_at: Timestamp;
}

export interface RoutingExplanation {
  task_id: string;
  decisions: RouteDecision[];
}

export interface SimulateRoutingRequest {
  project: string;
  team: string;
  goal: string;
  tasks?: PlanTask[];
}

export interface SimulatedRoute {
  task: string;
  complexity: ComplexityBand;
  risk: RiskLevel;
  selected: string | null;
  reason: string;
  candidates: CandidateEvaluation[];
}

export interface SimulateRoutingResponse {
  results: SimulatedRoute[];
}

export type ReservationKind =
  | { kind: "worker_slot" }
  | { kind: "inference_slot"; pool: string }
  | { kind: "spend"; amount: Money }
  | { kind: "quota"; units: number; unit: string };

export type ReservationState = "held" | "consumed" | "released";

export interface Reservation {
  id: string;
  run_id: string;
  task_id: string | null;
  route: string | null;
  kind: ReservationKind;
  state: ReservationState;
  created_at: Timestamp;
  updated_at: Timestamp;
}

export interface UsageRecord {
  run_id: string;
  task_id: string | null;
  worker_id: string | null;
  route: string | null;
  billing_mode: BillingMode;
  input_tokens: number | null;
  output_tokens: number | null;
  spend: [Money, Provenance] | null;
  wall_ms: number | null;
  local_compute_ms: number | null;
  plan_review: boolean;
  recorded_at: Timestamp;
}

export interface RunUsage {
  run_id: string;
  records: UsageRecord[];
  reservations: Reservation[];
}

// ---- Plans, Reviews, Questions, Decisions & Approvals ----------------------

export type PlanState =
  | "draft"
  | "review_pending"
  | "reviewing"
  | "waiting_clarification"
  | "revised"
  | "ready"
  | "approved"
  | "executing"
  | "completed"
  | "superseded"
  | "canceled";

export interface PlanTask {
  key: string;
  title: string;
  description: string;
  deliverables: string[];
  acceptance_checks: string[];
  depends_on: string[];
  complexity: ComplexityBand;
  risk: RiskLevel;
  family: string | null;
  required_capabilities: ModelCapability[];
  file_boundaries: string[];
}

export interface PlanContent {
  summary: string;
  tasks: PlanTask[];
  assumptions: string[];
  risks: string[];
  alternatives: string[];
  required_reviews: string[];
  verification: string[];
  rollback: string[];
  estimated_workload: string | null;
}

export interface PlanBasis {
  goal: string;
  constraints: string[];
  base_commit: string | null;
  policy_version: ContentDigest;
  review_mode: PlanReviewMode;
  scope: ScopeRef | null;
}

export interface PlanRevision {
  plan_id: string;
  revision: number;
  basis: PlanBasis;
  content: PlanContent;
  digest: ContentDigest;
  digest_schema: number;
  author: Actor;
  created_at: Timestamp;
}

export interface Plan {
  id: string;
  project: string;
  team: string;
  state: PlanState;
  current_revision: number;
  review_rounds: number;
  created_at: Timestamp;
  updated_at: Timestamp;
}

export type FindingSeverity = "blocking" | "non_blocking";

export type FindingDisposition =
  | { disposition: "open" }
  | { disposition: "accepted" }
  | { disposition: "rejected"; reason: string }
  | { disposition: "deferred" }
  | { disposition: "user_decision_needed" };

export interface ReviewFinding {
  id: string;
  plan_id: string;
  revision: number;
  severity: FindingSeverity;
  section_or_task: string;
  evidence: string;
  suggested_change: string;
  disposition: FindingDisposition;
  response: string | null;
  created_at: Timestamp;
}

export interface Answer {
  text: string;
  answered_by: Actor;
  answered_at: Timestamp;
}

export interface ClarificationQuestion {
  id: string;
  plan_id: string;
  revision: number;
  question: string;
  why_needed: string;
  options: string[];
  recommended_default: string | null;
  blocking: boolean;
  answer: Answer | null;
  created_at: Timestamp;
}

export type DecisionSubject =
  | { kind: "clarification"; question_id: string }
  | { kind: "finding"; finding_id: string }
  | { kind: "routing"; task_id: string }
  | { kind: "other" };

export interface Decision {
  id: string;
  run_id: string | null;
  plan_id: string | null;
  subject: DecisionSubject;
  summary: string;
  decided_by: Actor;
  decided_at: Timestamp;
}

export interface DecisionList {
  decisions: Decision[];
}

export type ApprovalSubject =
  | { kind: "plan_revision"; plan_id: string; revision: number; digest: ContentDigest }
  | { kind: "scope_revision"; scope_id: string; revision: number; digest: ContentDigest }
  | { kind: "provider_request"; worker_id: string; request_id: string; action: string }
  | { kind: "operation"; task_id: string | null; operation: string; detail: string };

export type ApprovalState = "pending" | "granted" | "denied" | "revoked" | "stale";

export interface Approval {
  id: string;
  run_id: string | null;
  subject: ApprovalSubject;
  state: ApprovalState;
  requested_at: Timestamp;
  resolved_by: Actor | null;
  resolved_at: Timestamp | null;
  reason: string | null;
}

export interface ApprovalList {
  approvals: Approval[];
}

export interface ApprovalView {
  approval_id: string;
  approval: Approval;
}

export type ApprovalDecision = "grant" | "deny";

export interface ResolveApprovalRequest {
  decision: ApprovalDecision;
  reason?: string | null;
}

export interface PlanView {
  plan: Plan;
  revisions: PlanRevision[];
  findings: ReviewFinding[];
  questions: ClarificationQuestion[];
  decisions: Decision[];
  approvals: Approval[];
  blocked_reason: string | null;
}

export interface AnswerQuestionRequest {
  answer: string;
}

export interface AnswerQuestionResponse {
  question_id: string;
  question: ClarificationQuestion;
}

export interface ApprovePlanRequest {
  revision: number;
}

export interface RunStatus {
  run: Run;
  tasks: Task[];
  workers: Worker[];
  pending_approvals: Approval[];
  open_questions: ClarificationQuestion[];
}

// ---- Messages & Events -----------------------------------------------------

export type MessageState = "pending" | "delivered" | "acked" | "failed";
export type OutputStream = "assistant" | "stderr";

export interface OperatorMessageRequest {
  body: string;
  correlation_id?: string | null;
  idempotency_key?: string | null;
}

export interface MessageAccepted {
  message_id: string;
  state: MessageState;
  inserted: boolean;
}

export type KnownEventKind =
  | { type: "run_created"; project: string; team: string }
  | { type: "run_state_changed"; from: RunState; to: RunState; reason: string | null }
  | { type: "task_created"; task_id: string; title: string }
  | {
      type: "task_state_changed";
      task_id: string;
      from: TaskState;
      to: TaskState;
      reason: string | null;
    }
  | { type: "worker_spawned"; worker_id: string; profile: string; route: string | null }
  | { type: "worker_state_changed"; worker_id: string; from: WorkerState; to: WorkerState }
  | { type: "worker_output"; worker_id: string; stream: OutputStream; text: string }
  | { type: "message_queued"; message_id: string; sender: Actor; recipient: string }
  | { type: "message_state_changed"; message_id: string; to: MessageState }
  | { type: "plan_revision_created"; plan_id: string; revision: number; digest: ContentDigest }
  | { type: "plan_state_changed"; plan_id: string; from: PlanState; to: PlanState }
  | { type: "review_finding_recorded"; plan_id: string; finding_id: string }
  | { type: "clarification_requested"; plan_id: string; question_id: string }
  | { type: "clarification_answered"; plan_id: string; question_id: string }
  | { type: "approval_requested"; approval_id: string; summary: string }
  | { type: "approval_resolved"; approval_id: string; state: ApprovalState }
  | { type: "route_selected"; task_id: string; route: string; reason: string }
  | { type: "route_escalated"; task_id: string; from: string; to: string; reason: string }
  | { type: "reservation_changed"; reservation_id: string; state: ReservationState }
  | { type: "policy_denied"; code: string; message: string }
  | { type: "diagnostic"; level: string; message: string };

export type EventKind = KnownEventKind | { type: string; [key: string]: unknown };

export interface EventRecord {
  sequence: number;
  run_id: string | null;
  at: Timestamp;
  actor: Actor;
  kind: EventKind;
}

export interface LogsResponse {
  events: EventRecord[];
  next_after: number;
}

// ---- Resilience operator surfaces (Task 12) ---------------------------------

/** How a reset or wake time is known: reported, predicted, or not at all. */
export type ResetLabel = "provider" | "estimated" | "unknown";

export type BucketState = "healthy" | "cooling_down" | "exhausted" | "circuit_open";

export interface ProxyCompatView {
  state: "verified" | "unverified" | "incompatible";
  reason: string;
}

export interface RouteHealth {
  route: string;
  profile: string;
  provider: string | null;
  harness: string | null;
  account: string | null;
  model: string | null;
  billing: string;
  state: BucketState;
  until: string | null;
  reset: ResetLabel;
  evidence: string | null;
  cap_bp: number | null;
  used_bp: number | null;
  unenforced: boolean;
  cap_unenforceable: boolean;
  pool: string | null;
  proxy: ProxyCompatView | null;
}

export interface RoutesHealth {
  routes: RouteHealth[];
}

export interface PoolMemberView {
  profile: string;
  priority: number;
  harness: string | null;
  account: string | null;
  cap_bp: number | null;
  switch_point_bp: number | null;
  used_bp: number | null;
  state: BucketState;
  until: string | null;
  reset: ResetLabel;
  proxy: ProxyCompatView | null;
}

export interface PoolView {
  name: string;
  provider: string;
  switch_threshold_bp: number;
  in_session: boolean;
  terms_acknowledged: boolean;
  tier1_active: boolean;
  tier1_reason: string;
  members: PoolMemberView[];
}

export interface PoolList {
  pools: PoolView[];
}

export type RunHealthSummary =
  "healthy" | "degraded" | "blocked-on-dependencies" | "waiting-user" | "completed";

/** Serde external tagging of the daemon's recovery state machine. */
export type RecoveryState =
  | "draining"
  | "checkpointed"
  | "reserved"
  | "restoring"
  | "done"
  | { waiting: { wake_at: string | null; reason: string } }
  | { needs_review: { reason: string } };

export interface RecoveryView {
  task_id: string;
  title: string;
  task_state: TaskState;
  generation: number;
  state: RecoveryState;
  from_route: string;
  to_route: string | null;
  tier: string;
  incident: string;
  evidence: string;
  wake_at: string | null;
  wake: ResetLabel;
  blocked_reason: string | null;
  resumable: boolean;
}

export interface ReviewWaitView {
  task_id: string;
  commit: string | null;
  reason: string;
}

export interface RunRecovery {
  run_id: string;
  summary: RunHealthSummary;
  deadline: string | null;
  recoveries: RecoveryView[];
  review_waits: ReviewWaitView[];
  failovers: number;
  coordinator_generation: number;
}

export interface ResumeRecoveryRequest {
  extend_minutes?: number;
}

export type RecoveryActionOutcome =
  | { kind: "resumed"; route: string; tier: string; worker: string }
  | { kind: "waiting"; wake_at: string | null; reason: string }
  | { kind: "needs_review"; reason: string }
  | { kind: "abandoned" }
  | { kind: "superseded" }
  | { kind: "started" };

export interface RecoveryActionResponse {
  outcome: RecoveryActionOutcome;
  message: string;
}
