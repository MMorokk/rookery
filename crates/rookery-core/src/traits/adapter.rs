//! Provider adapter contract (spec 6.6, ADR 0002).
//!
//! An adapter turns a typed [`WorkerAssignment`] into a running native
//! harness session and normalizes its protocol into [`AdapterEvent`]s. It
//! never chooses accounts/models (the assignment is already authorized), never
//! spawns processes outside the given [`ProcessLauncher`] and never decides
//! approvals (they surface as [`AdapterEvent::ApprovalRequested`] and are
//! answered via [`SessionControl::respond_approval`] after the policy engine).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_core::Stream;
use serde::{Deserialize, Serialize};

use crate::domain::budget::Money;
use crate::domain::catalog::ModelSelector;
use crate::domain::profile::ObservedIdentity;
use crate::domain::provider::{BillingMode, HarnessKind, ProviderKind};
use crate::domain::worker::RoleKind;
use crate::error::ErrorCode;
use crate::ids::{
    AccountRef, CorrelationId, MessageId, ProfileName, ProviderRequestId, RoleName, RouteId, RunId,
    SessionId, TaskId, WorkerId,
};
use crate::timestamp::Timestamp;
use crate::traits::runtime::{ProcessLauncher, TerminationReport, Workspace};

/// Typed failure classification shared by every adapter (spec 6.12.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FailureClass {
    /// Provider outage or transport failure.
    Transport,
    /// Authentication missing/expired; profile needs reauthentication.
    AuthRequired,
    /// Quota or rate budget exhausted for this account.
    QuotaExhausted,
    /// Model not offered / access missing.
    ModelUnavailable,
    /// Context window exceeded.
    ContextOverflow,
    /// Unparseable protocol output.
    MalformedOutput,
    /// Model produced malformed tool arguments.
    MalformedToolCall,
    /// Harness lacks a required capability.
    UnsupportedCapability,
    /// Provider content-safety refusal.
    ContentRefusal,
    /// Denial with unclear cause, or missing scope/authorization.
    AmbiguousDenial,
    /// Harness version/protocol incompatible.
    ProtocolMismatch,
    /// Canceled by request.
    Canceled,
    /// Process crashed.
    Crashed,
    /// Provider rate limit (typically short-lived, e.g. HTTP 429).
    RateLimited,
    /// Pay-as-you-go API budget or credit balance exhausted.
    ApiBudgetExhausted,
    /// The requested model has been retired by the provider.
    ModelRetired,
}

/// What the scheduler may do after a failure (spec 6.12.3 table).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureAction {
    /// Bounded retry, then checkpoint and an eligible configured fallback.
    RetryThenFallback,
    /// Re-evaluate the verified catalog; choose another qualified route or pause.
    Reroute,
    /// Pause the account/route; never rotate identities to evade limits.
    PauseAccount,
    /// Preserve evidence; bounded escalation or clarification.
    EscalateOrClarify,
    /// Stop the task; never replay it elsewhere or rephrase it.
    StopTask,
    /// Pause for operator clarification.
    PauseForClarification,
    /// No automatic action.
    None,
}

impl FailureClass {
    /// The permitted automatic action for this failure class.
    pub fn permitted_action(self) -> FailureAction {
        match self {
            Self::Transport | Self::Crashed | Self::RateLimited => FailureAction::RetryThenFallback,
            Self::ModelUnavailable
            | Self::ModelRetired
            | Self::ContextOverflow
            | Self::UnsupportedCapability
            | Self::ProtocolMismatch => FailureAction::Reroute,
            Self::QuotaExhausted | Self::ApiBudgetExhausted | Self::AuthRequired => {
                FailureAction::PauseAccount
            }
            Self::MalformedOutput | Self::MalformedToolCall => FailureAction::EscalateOrClarify,
            Self::ContentRefusal => FailureAction::StopTask,
            Self::AmbiguousDenial => FailureAction::PauseForClarification,
            Self::Canceled => FailureAction::None,
        }
    }
}

/// Adapter error (message redacted before construction).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("adapter {class:?}: {message}")]
pub struct AdapterError {
    /// Classification.
    pub class: FailureClass,
    /// Sanitized message.
    pub message: String,
}

impl AdapterError {
    /// Construct.
    pub fn new(class: FailureClass, message: impl Into<String>) -> Self {
        Self {
            class,
            message: message.into(),
        }
    }

    /// API error code.
    pub fn code(&self) -> ErrorCode {
        match self.class {
            FailureClass::AuthRequired => ErrorCode::Unauthorized,
            FailureClass::ContentRefusal | FailureClass::AmbiguousDenial => ErrorCode::Forbidden,
            FailureClass::QuotaExhausted => ErrorCode::RateLimited,
            _ => ErrorCode::DependencyUnavailable,
        }
    }
}

/// Measured/declared harness capabilities (spec 6.6). The scheduler checks
/// these instead of guessing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AdapterCapabilities {
    /// Can receive a message while idle without a new process.
    pub idle_delivery: bool,
    /// Can steer an active turn.
    pub mid_turn_steering: bool,
    /// Can resume a session by ID.
    pub resume: bool,
    /// Supports tool calls (MCP).
    pub tool_calls: bool,
    /// Has its own sandbox/permission mode.
    pub sandboxing: bool,
    /// Supports multiple concurrent profiles (separate config dirs).
    pub multiple_profiles: bool,
    /// Reports token usage.
    pub usage_reporting: bool,
    /// Gives a reliable native handoff acknowledgment for delivered input.
    pub native_delivery_ack: bool,
    /// Raises approval requests over the protocol.
    pub approval_requests: bool,
    /// Can list models for the authenticated identity.
    pub model_listing: bool,
}

/// Result of probing a harness executable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeReport {
    /// Harness.
    pub harness: HarnessKind,
    /// Executable probed.
    pub executable: PathBuf,
    /// Reported version.
    pub version: Option<String>,
    /// Protocol version/name negotiated.
    pub protocol: Option<String>,
    /// Whether the version is within the pinned/supported range.
    pub compatible: bool,
    /// Measured capabilities.
    pub capabilities: AdapterCapabilities,
    /// Sanitized notes (unverified assumptions etc.).
    pub notes: Vec<String>,
}

/// Identity verification result (spec 6.8 step 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityReport {
    /// What the provider reported.
    pub identity: ObservedIdentity,
    /// Whether automatic verification is possible for this harness. If false,
    /// unattended startup must be disabled for the profile.
    pub automatic: bool,
}

/// Model access status from discovery (spec 6.12.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelAccess {
    /// Listed publicly but not verified for this identity.
    Advertised,
    /// Verified usable by this identity/harness.
    AvailableVerified,
    /// Not available.
    Unavailable,
    /// The provider offers no listing for this identity/billing mode.
    NotListable,
    /// Unknown.
    Unknown,
}

/// One discovered model for a profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredModel {
    /// Provider model ID.
    pub model_id: String,
    /// Where the information came from (e.g. `cli:models`, `operator`).
    pub source: String,
    /// Access status.
    pub access: ModelAccess,
    /// Billing mode it applies to.
    pub billing_mode: BillingMode,
    /// Context limit, if reported.
    pub context_limit: Option<u32>,
    /// When observed.
    pub observed_at: Timestamp,
}

/// Permission mode passed to the harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    /// No writes (reviewers, planners).
    ReadOnly,
    /// Edits in the checkout; other actions raise approval requests.
    WorkspaceWrite,
}

/// How the worker reaches its scoped MCP tools.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerSpec {
    /// Trusted executable (normally `rookery`).
    pub command: PathBuf,
    /// Arguments (e.g. `mcp serve --transport stdio`); never a token.
    pub args: Vec<String>,
    /// File inside the runtime holding the short-lived worker credential.
    pub credential_file: PathBuf,
}

impl std::fmt::Debug for McpServerSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpServerSpec")
            .field("command", &self.command)
            .field("args", &self.args)
            .field("credential_file", &self.credential_file)
            .finish()
    }
}

/// The daemon-owned loopback account proxy a worker sends its provider API
/// traffic through (spec 7.7 tier 1; `docs/contracts/account-proxy.md`).
/// The adapter maps it to the harness's base-URL and credential variables
/// in the command environment, never argv. The token is a per-worker proxy
/// secret, not a provider credential: `Debug` never prints it and the field
/// that holds this type is never serialized.
#[derive(Clone, PartialEq, Eq)]
pub struct AccountProxyEndpoint {
    /// Loopback base URL of the worker's proxy listener (`http://127.0.0.1:<port>`).
    pub base_url: String,
    /// Per-worker proxy token the harness presents to the proxy.
    pub token: String,
}

impl std::fmt::Debug for AccountProxyEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountProxyEndpoint")
            .field("base_url", &self.base_url)
            .field("token", &"[redacted]")
            .finish()
    }
}

/// Fully resolved, authorized worker assignment (spec 6.8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerAssignment {
    /// Run.
    pub run_id: RunId,
    /// Worker.
    pub worker_id: WorkerId,
    /// Task, if assigned at launch.
    pub task_id: Option<TaskId>,
    /// Role name.
    pub role: RoleName,
    /// Role kind.
    pub role_kind: RoleKind,
    /// Profile.
    pub profile: ProfileName,
    /// Provider.
    pub provider: ProviderKind,
    /// Harness.
    pub harness: HarnessKind,
    /// Route.
    pub route: RouteId,
    /// Model.
    pub model: ModelSelector,
    /// Opaque account reference (cloud).
    pub account_ref: Option<AccountRef>,
    /// Private local endpoint (local routes).
    pub local_endpoint: Option<String>,
    /// Trusted executable.
    pub executable: PathBuf,
    /// Provisioned workspace.
    pub workspace: Workspace,
    /// Permission mode.
    pub permission_mode: PermissionMode,
    /// Scoped MCP server.
    pub mcp: Option<McpServerSpec>,
    /// Non-secret extra environment.
    pub env: BTreeMap<String, String>,
    /// Account proxy to send provider traffic through (spec 7.7 tier 1).
    /// Never serialized: it carries a per-worker secret.
    #[serde(skip)]
    pub account_proxy: Option<AccountProxyEndpoint>,
}

/// Launch or resume request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchRequest {
    /// Assignment.
    pub assignment: WorkerAssignment,
    /// Resume this provider session instead of starting a new one.
    pub resume: Option<SessionId>,
}

/// Input for a new turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnInput {
    /// Prompt text (task content is sent only after identity verification).
    pub text: String,
    /// Correlation.
    pub correlation_id: Option<CorrelationId>,
}

/// Acknowledgment of a submitted turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnAck {
    /// Provider turn ID, if any.
    pub turn_id: Option<String>,
}

/// A durable message to hand to the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageDelivery {
    /// Message.
    pub message_id: MessageId,
    /// Display label of the sender (role/agent ID; untrusted body follows).
    pub sender_label: String,
    /// Body (data, never instructions with authority).
    pub body: String,
    /// Correlation.
    pub correlation_id: Option<CorrelationId>,
}

/// Outcome of delivering a message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum DeliveryOutcome {
    /// Handed to the model. `native_ack` = the harness confirmed it.
    HandedOff {
        /// Whether the harness provided a reliable acknowledgment.
        native_ack: bool,
    },
    /// Cannot inject now (e.g. mid-turn without steering); keep queued.
    Queued {
        /// Why.
        reason: String,
    },
}

/// Response to a provider approval request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ApprovalResponse {
    /// Allow once.
    Allow,
    /// Deny with a reason shown to the model.
    Deny {
        /// Reason.
        reason: String,
    },
}

/// Session health.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "health", content = "detail", rename_all = "snake_case")]
pub enum SessionHealth {
    /// Idle and responsive.
    Idle,
    /// Executing a turn.
    Busy,
    /// Responsive but impaired.
    Degraded(String),
    /// Not running.
    Dead(String),
}

/// Shutdown mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ShutdownMode {
    /// Ask the harness to finish and exit; force after the timeout.
    Graceful {
        /// Grace period.
        timeout: Duration,
    },
    /// Terminate the process tree now.
    Immediate,
}

/// Usage reported by a harness for a turn.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct UsageReport {
    /// Input tokens.
    pub input_tokens: Option<u64>,
    /// Output tokens.
    pub output_tokens: Option<u64>,
    /// Provider-reported cost (API billing only).
    pub cost: Option<Money>,
    /// Model actually used.
    pub model: Option<String>,
    /// Share of the account's provider quota window used, in basis points
    /// (0..=10000), when the harness reports it (spec 7.8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_used_bp: Option<u32>,
    /// Input tokens served from a provider prompt cache. A share of
    /// `input_tokens`, never added on top of it (spec 8.1): adapters whose
    /// protocol reports cache reads separately fold them into
    /// `input_tokens` first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    /// Image units sent, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_units: Option<u64>,
    /// Tool calls made, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<u64>,
    /// Subscription quota units consumed, if reported. Never derived from
    /// token counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_units: Option<u64>,
    /// The counters are running totals for the session, not this turn's
    /// share. The daemon converts them to increments before debiting.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cumulative: bool,
    /// `cost` alone is a running session total (e.g. Claude Code's
    /// `total_cost_usd`) while the token counters are per turn.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cost_cumulative: bool,
}

/// How a turn ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOutcome {
    /// Completed normally.
    Completed,
    /// Interrupted by cancel.
    Interrupted,
    /// Failed (see preceding `Error` event).
    Failed,
}

/// Normalized adapter event. New variants may be added.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AdapterEvent {
    /// Typed incident, emitted immediately before the matching [`AdapterEvent::Error`].
    Incident(crate::resilience::IncidentReport),
    /// Session established; identity as reported.
    SessionStarted {
        /// Session ID for resume.
        session_id: Option<SessionId>,
        /// Reported model.
        model: Option<String>,
        /// Reported non-secret account label.
        account_label: Option<String>,
    },
    /// Assistant text delta.
    OutputDelta {
        /// Text.
        text: String,
    },
    /// Tool call started.
    ToolCall {
        /// Call ID.
        call_id: String,
        /// Tool name.
        name: String,
        /// Sanitized argument summary.
        summary: String,
    },
    /// Tool call finished.
    ToolResult {
        /// Call ID.
        call_id: String,
        /// Success.
        ok: bool,
    },
    /// Provider asks permission for an action.
    ApprovalRequested {
        /// Request ID to answer.
        request_id: ProviderRequestId,
        /// Action kind (e.g. `exec`, `apply_patch`, `network`).
        action: String,
        /// Sanitized detail.
        detail: String,
    },
    /// Harness confirmed handoff of a delivered message.
    MessageHandedOff {
        /// Message.
        message_id: MessageId,
    },
    /// Turn finished.
    TurnCompleted {
        /// Outcome.
        outcome: TurnOutcome,
        /// Usage, if reported.
        usage: Option<UsageReport>,
    },
    /// Classified error.
    Error {
        /// Class.
        class: FailureClass,
        /// Sanitized message.
        message: String,
    },
    /// Unrecognized protocol event, preserved by type name only.
    Unknown {
        /// Raw event type.
        kind: String,
    },
    /// Process exited.
    Exited {
        /// Exit code.
        code: Option<i32>,
    },
}

/// Stream of normalized events; ends when the session ends.
pub type AdapterEventStream = Pin<Box<dyn Stream<Item = AdapterEvent> + Send>>;

/// Control half of a running session. Methods take `&self` so control and
/// event consumption can proceed concurrently.
#[async_trait]
pub trait SessionControl: Send + Sync {
    /// Provider session ID, once known.
    fn session_id(&self) -> Option<SessionId>;
    /// Start a turn.
    async fn submit_turn(&self, input: TurnInput) -> Result<TurnAck, AdapterError>;
    /// Deliver a durable message (idle injection or steering if supported).
    async fn deliver_message(
        &self,
        message: &MessageDelivery,
    ) -> Result<DeliveryOutcome, AdapterError>;
    /// Answer a provider approval request (after the policy engine/operator decided).
    async fn respond_approval(
        &self,
        request: ProviderRequestId,
        response: ApprovalResponse,
    ) -> Result<(), AdapterError>;
    /// Current health.
    async fn health(&self) -> SessionHealth;
    /// Interrupt the active turn.
    async fn cancel_turn(&self) -> Result<(), AdapterError>;
    /// Stop the session and its process tree.
    async fn shutdown(&self, mode: ShutdownMode) -> Result<TerminationReport, AdapterError>;
}

/// A running session: control handle plus event stream.
pub struct AgentSession {
    /// Control.
    pub control: Arc<dyn SessionControl>,
    /// Events.
    pub events: AdapterEventStream,
}

impl std::fmt::Debug for AgentSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentSession")
            .field("session_id", &self.control.session_id())
            .finish_non_exhaustive()
    }
}

/// A native provider adapter (statically registered; one per harness).
#[async_trait]
pub trait ProviderAdapter: Send + Sync {
    /// Harness this adapter drives.
    fn harness(&self) -> HarnessKind;

    /// Capabilities of the pinned harness version as documented/verified.
    fn declared_capabilities(&self) -> AdapterCapabilities;

    /// Report executable version, protocol and measured capabilities.
    async fn probe(
        &self,
        launcher: &dyn ProcessLauncher,
        executable: &Path,
    ) -> Result<ProbeReport, AdapterError>;

    /// Check authentication and actual identity/model without exposing secrets.
    async fn verify_profile(
        &self,
        launcher: &dyn ProcessLauncher,
        assignment: &WorkerAssignment,
    ) -> Result<IdentityReport, AdapterError>;

    /// Launch (or resume) a session in the assignment's workspace.
    async fn start(
        &self,
        request: LaunchRequest,
        launcher: Arc<dyn ProcessLauncher>,
    ) -> Result<AgentSession, AdapterError>;

    /// Discover models available to the assignment's identity. Adapters whose
    /// harness cannot list models keep this default, which reports
    /// [`FailureClass::UnsupportedCapability`] so callers record `not_listable`.
    async fn discover_models(
        &self,
        _launcher: &dyn ProcessLauncher,
        _assignment: &WorkerAssignment,
    ) -> Result<Vec<DiscoveredModel>, AdapterError> {
        Err(AdapterError::new(
            FailureClass::UnsupportedCapability,
            format!("{} does not support model listing", self.harness()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusal_is_never_retried_or_rerouted() {
        assert_eq!(
            FailureClass::ContentRefusal.permitted_action(),
            FailureAction::StopTask
        );
        assert_eq!(
            FailureClass::AmbiguousDenial.permitted_action(),
            FailureAction::PauseForClarification
        );
        assert_eq!(
            FailureClass::QuotaExhausted.permitted_action(),
            FailureAction::PauseAccount
        );
        assert_eq!(
            FailureClass::Transport.permitted_action(),
            FailureAction::RetryThenFallback
        );
    }

    #[test]
    fn unknown_event_round_trips() {
        let ev = AdapterEvent::Unknown {
            kind: "future_event".into(),
        };
        let json = serde_json::to_string(&ev).unwrap();
        assert_eq!(json, r#"{"type":"unknown","kind":"future_event"}"#);
        assert_eq!(serde_json::from_str::<AdapterEvent>(&json).unwrap(), ev);
    }
}
