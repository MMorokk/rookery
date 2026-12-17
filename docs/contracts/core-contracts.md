# rookery-core contract map

Status: accepted (Task 1). Rustdoc is authoritative; this is the index.

| Module | Key items | Consumers |
| --- | --- | --- |
| `ids` | `RunId`, `TaskId`, `WorkerId` (`agent-`), `PlanId`, `MessageId`, `CorrelationId`, `ScopeId`, `ReservationId`, `FindingId`, `QuestionId`, `DecisionId`, `ApprovalId`, `WorkspaceId`, `ProcessId`, `ProviderRequestId`; names `ProfileName`, `RouteId`, `ProjectId`, `TeamName`, `RoleName`, `RuntimeLabel`, `AccountRef`, `LocalModelRef`, `TaskKey`; `RevisionNumber`, `SessionId`, `IdempotencyKey`, `CommitSha` | all |
| `timestamp` | `Timestamp` (UTC ms, RFC 3339, `unix_millis`) | all |
| `digest` | `ContentDigest` (`sha256:`), `canonical_json` (null/empty members omitted, ADR 0005 §7) | plans, scopes, policy |
| `domain::provider` | `ProviderKind`, `HarnessKind`, `BillingMode`, `DataPolicy`, `ModelCapability`, `QualityTier`, `ComplexityBand`, `RiskLevel`, `Actor` | all |
| `domain::{task,run,worker,message,plan,security}` | records + state machines (`StateMachine::{can_transition_to,transition,is_terminal}`) | store, server, UIs |
| `domain::catalog` | `RouteEntry`, `ModelSelector`, `CostInfo`, `RouteDecision`, `CandidateEvaluation` | routing (T3), store, UIs |
| `domain::{review,approval,budget,event,profile}` | findings, questions, decisions, code reviews, digest-bound approvals, reservations/usage, events, profiles | T2, T4, T7 |
| `config` | `WorkspaceManifest`, `MachineConfig`, `DependencyLock`, `authorize` → `EffectivePolicy` (`version` digest), `ConfigError`/`ConfigIssue` | CLI, server, routing |
| `policy` | `PolicyEngine`, `PolicyDecision`, `DenyReason`, `DenyCode`, `Operation` | server, routing, planning |
| `traits` | `Clock` (+`SystemClock`, `ManualClock`); `store::{Store, RunStore, TaskStore, WorkerStore, MessageStore, EventStore, PlanStore, ApprovalStore, BudgetStore, ProfileStore, ScopeStore, KnowledgeStore, RuntimeRecordStore, StoreMaintenance}`; `adapter::{ProviderAdapter, SessionControl, AgentSession, AdapterEvent, FailureClass}`; `runtime::{RuntimeManager, ProcessLauncher, BoundLauncher, CommandSpec, Workspace}` | T2, T5, T6, T7 |
| `api` | `operator`, `worker` DTOs + paths + MCP tool names, `ApiError`, `ErrorCode` | T7, T8, T9, T10 |
| `redact` | `redact`, `register_secret`, `RedactingMakeWriter` | all |
| `error` | `Error`, `ExitCode`, `ErrorCode`, `InvalidTransition` | all |

Contract rules: ADR 0001 (additive changes only), ADR 0002 (async-trait),
ADR 0008 (adapters spawn through the runtime).
