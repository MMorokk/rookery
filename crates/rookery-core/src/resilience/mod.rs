//! Typed incident contract for provider failures (spec 7.1, ADR 0016).
//!
//! Adapters classify a failure into an [`IncidentReport`]; the daemon decides
//! what to do with it. Reports carry only redacted, bounded evidence.

pub mod checkpoint;

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use time::macros::format_description;
use time::PrimitiveDateTime;

use crate::domain::provider::ProviderKind;
use crate::domain::worker::RoleKind;
use crate::ids::{AccountRef, AttemptId, OperationId, RoleName, RouteId, RunId, TaskId};
use crate::redact::redact;
use crate::timestamp::Timestamp;
use crate::traits::adapter::FailureClass;

/// Maximum bytes of evidence kept on an incident.
pub const MAX_EVIDENCE_BYTES: usize = 512;

/// Longest Retry-After delay accepted; anything larger is treated as unknown.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// What a quota bucket is scoped to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BucketScope {
    /// All usage of one account.
    Account,
    /// One model on one account.
    Model,
    /// Shared across an organization.
    Organization,
}

/// The unit a provider rate/quota limit applies to.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QuotaBucket {
    /// Provider serving the bucket.
    pub provider: ProviderKind,
    /// Account, when known.
    #[serde(default)]
    pub account: Option<AccountRef>,
    /// Model, when the limit is model-scoped.
    #[serde(default)]
    pub model: Option<String>,
    /// Scope of the limit.
    pub scope: BucketScope,
}

/// Where a reset time came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResetSource {
    /// A response header such as `Retry-After`.
    ProviderHeader,
    /// The structured error body.
    ProviderBody,
    /// No reset time was provided.
    Unknown,
}

/// How the classification was reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confidence {
    /// A typed provider error code or status.
    Typed,
    /// Matched from message text.
    Heuristic,
}

/// A classified provider failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentReport {
    /// Failure classification.
    pub class: FailureClass,
    /// Affected quota bucket, when known.
    #[serde(default)]
    pub bucket: Option<QuotaBucket>,
    /// When the adapter observed the failure.
    pub observed_at: Timestamp,
    /// When the provider says capacity returns.
    #[serde(default)]
    pub retry_after: Option<Timestamp>,
    /// Origin of `retry_after`.
    pub reset_source: ResetSource,
    /// Classification confidence.
    pub confidence: Confidence,
    /// Redacted evidence, at most [`MAX_EVIDENCE_BYTES`] bytes.
    pub evidence: String,
}

impl IncidentReport {
    /// Build a report. `evidence` is redacted, then truncated on a character
    /// boundary to [`MAX_EVIDENCE_BYTES`].
    pub fn new(
        class: FailureClass,
        bucket: Option<QuotaBucket>,
        observed_at: Timestamp,
        retry_after: Option<Timestamp>,
        reset_source: ResetSource,
        confidence: Confidence,
        evidence: impl AsRef<str>,
    ) -> Self {
        let redacted = redact(evidence.as_ref());
        let mut end = redacted.len().min(MAX_EVIDENCE_BYTES);
        while !redacted.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            class,
            bucket,
            observed_at,
            retry_after,
            reset_source,
            confidence,
            evidence: redacted[..end].to_owned(),
        }
    }
}

/// Parse an HTTP `Retry-After` value (RFC 9110 section 10.2.3) into an
/// absolute time. Accepts delay-seconds and IMF-fixdate. Malformed values,
/// dates before `now`, and delays above 7 days yield `None` (unknown).
pub fn parse_retry_after(value: &str, now: Timestamp) -> Option<Timestamp> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let delay = if value.bytes().all(|b| b.is_ascii_digit()) {
        Duration::from_secs(value.parse::<u64>().ok()?)
    } else {
        let fmt = format_description!(
            "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
        );
        let dt = PrimitiveDateTime::parse(value, &fmt).ok()?.assume_utc();
        let at = Timestamp::from_unix_millis((dt.unix_timestamp_nanos() / 1_000_000) as i64)?;
        if at < now {
            return None;
        }
        at.since(now)
    };
    if delay > MAX_RETRY_AFTER {
        return None;
    }
    Some(now.add(delay))
}

/// Health of a quota bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BucketState {
    /// Usable.
    Healthy,
    /// Temporarily avoided until `until`.
    CoolingDown,
    /// Quota or credit exhausted until `until` (or unknown).
    Exhausted,
    /// Repeated failures opened the circuit.
    CircuitOpen,
}

/// Persisted health of one quota bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CooldownRecord {
    /// The bucket.
    pub bucket: QuotaBucket,
    /// Current state.
    pub state: BucketState,
    /// When the bucket may be used again, if known.
    #[serde(default)]
    pub until: Option<Timestamp>,
    /// Origin of `until`.
    pub reset_source: ResetSource,
    /// The incident that produced this state.
    pub last_incident: IncidentReport,
    /// Consecutive failures observed.
    pub consecutive_failures: u32,
    /// Runs whose resilience-off pause holds this bucket (spec ruling R22).
    /// The bucket stays blocked while any owner remains; resuming a run
    /// removes only its own entry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pause_owners: Vec<RunId>,
}

/// Why a recovery is waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryWait {
    /// Waiting for provider capacity.
    Capacity,
    /// Waiting for a permission decision.
    Permission,
    /// Waiting for budget.
    Budget,
    /// Waiting for identity or authentication.
    Identity,
    /// Waiting for review.
    Review,
    /// Operator paused it.
    OperatorPause,
    /// An effect of unknown outcome needs resolving.
    UnknownEffect,
    /// The run deadline passed or precedes the reset.
    Deadline,
}

/// Step of the fenced recovery transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryState {
    /// Draining the failed worker.
    Draining,
    /// Checkpoint captured.
    Checkpointed,
    /// Replacement route reserved.
    Reserved,
    /// Restoring onto the new route.
    Restoring,
    /// Parked until something changes.
    Waiting {
        /// When to look again, if known.
        #[serde(default)]
        wake_at: Option<Timestamp>,
        /// What it waits for.
        reason: RecoveryWait,
    },
    /// Quarantined for an operator.
    NeedsReview {
        /// Why.
        reason: String,
    },
    /// Finished.
    Done,
}

impl RecoveryState {
    /// `Done` is the only terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Done)
    }

    /// Whether the recovery driver may move from `self` to `next` (spec 7.5):
    /// forward through draining, checkpointed, reserved and restoring; any
    /// live state may quarantine or finish; a wait may re-enter selection; a
    /// quarantine only finishes or re-enters selection after operator review.
    pub fn can_advance_to(&self, next: &Self) -> bool {
        use RecoveryState::*;
        match (self, next) {
            (Done, _) => false,
            (NeedsReview { .. }, Done | Checkpointed) => true,
            (NeedsReview { .. }, _) => false,
            (_, NeedsReview { .. } | Done) => true,
            (Draining, Checkpointed) => true,
            (Checkpointed, Reserved | Waiting { .. }) => true,
            (Waiting { .. }, Waiting { .. }) => self != next,
            (Waiting { .. }, Checkpointed | Reserved) => true,
            (Reserved, Restoring) => true,
            _ => false,
        }
    }
}

/// How far a switch reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SwitchTier {
    /// Inside the live session (account proxy).
    InSession,
    /// Another account of the same pool, new session.
    PoolRoute,
    /// A different provider.
    Provider,
    /// The same route again.
    SameRoute,
}

/// Persisted recovery of one task. `generation` is the fence value issued by
/// `begin_recovery` (the task's generation after the bump).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryRecord {
    /// Task.
    pub task: TaskId,
    /// Run.
    pub run: RunId,
    /// Fence generation.
    pub generation: u64,
    /// Step.
    pub state: RecoveryState,
    /// Triggering incident.
    pub incident: IncidentReport,
    /// Route that failed.
    pub from_route: RouteId,
    /// Replacement route, once chosen.
    #[serde(default)]
    pub to_route: Option<RouteId>,
    /// Switch tier.
    pub tier: SwitchTier,
    /// Checkpoint manifest digest.
    #[serde(default)]
    pub checkpoint: Option<String>,
    /// Handoff note passed to the replacement: redacted, size-capped
    /// untrusted data built from the old worker's own recorded events (spec
    /// 7.9). Never evidence of success, approval or permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_note: Option<String>,
    /// Role the recovered worker held, when it was not the run's default
    /// task role (a lead): the replacement is launched in the same role.
    /// Absent for ordinary task workers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<RoleName>,
    /// Kind of [`RecoveryRecord::role`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_kind: Option<RoleKind>,
    /// Operator `recovery resume --continue-in-place` (ADR 0018): the
    /// replacement continues on this existing workspace of the task, with no
    /// checkpoint captured. Absent for every other recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_place: Option<crate::ids::WorkspaceId>,
    /// Last change.
    pub updated_at: Timestamp,
}

/// A durable dispatch intent, committed before a worker launches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptRecord {
    /// Attempt.
    pub attempt: AttemptId,
    /// Task.
    pub task: TaskId,
    /// Task generation the attempt belongs to.
    pub generation: u64,
    /// Route.
    pub route: RouteId,
    /// When the intent was committed.
    pub intent_committed_at: Timestamp,
    /// Whether a worker was actually launched.
    pub launched: bool,
}

/// Latest reported usage of one account's quota window (spec 7.8). Usage is
/// known only from provider or harness reports; `None` means unknown.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct AccountUsage {
    /// Fraction of the provider limit used, in `[0, 1]`, when reported.
    #[serde(default)]
    pub used_fraction: Option<f64>,
    /// When the usage was observed.
    pub observed_at: Timestamp,
}

/// Failover and retry counters of a run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailoverCounters {
    /// Failovers per task.
    #[serde(default)]
    pub per_task: BTreeMap<TaskId, u32>,
    /// Failovers in the whole run.
    #[serde(default)]
    pub per_run: u32,
    /// Transient retries per task.
    #[serde(default)]
    pub retries: BTreeMap<TaskId, u32>,
    /// Reviewer replacements per reviewed target (`plan:<id>` or
    /// `change:<task>@<sha>`), also counted in `per_run`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub per_review_target: BTreeMap<String, u32>,
}

/// Counter increments committed with a dispatch intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailoverDelta {
    /// Task the counters belong to.
    pub task: TaskId,
    /// This dispatch is a failover.
    pub failover: bool,
    /// This dispatch is a transient retry.
    pub retry: bool,
}

/// Idempotency key of a usage report.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UsageKey {
    /// Attempt that produced the usage.
    pub attempt: AttemptId,
    /// Provider event identifier within the attempt.
    pub provider_event: String,
}

/// Kind of externally visible effect (spec 7.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EffectKind {
    /// Shell command with side effects.
    Shell,
    /// Result submission.
    Submission,
    /// Publication outside the workspace.
    Publish,
    /// Administrative change.
    AdminChange,
    /// GUI action.
    GuiAction,
}

impl EffectKind {
    /// Stable wire name, hashed into operation IDs: never change a value.
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Shell => "shell",
            Self::Submission => "submission",
            Self::Publish => "publish",
            Self::AdminChange => "admin_change",
            Self::GuiAction => "gui_action",
        }
    }
}

/// Lifecycle of an effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EffectState {
    /// Intended, not yet sent.
    Intended,
    /// Sent; outcome not yet observed.
    Dispatched,
    /// Outcome observed.
    Confirmed,
    /// Outcome cannot be determined.
    Unknown,
    /// Known not to have happened.
    Failed,
}

/// Durable record of an intended effect, deduplicated across providers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectIntent {
    /// Operation, independent of the attempt.
    pub op: OperationId,
    /// Task.
    pub task: TaskId,
    /// Kind.
    pub kind: EffectKind,
    /// Digest of the effect payload.
    pub payload_digest: String,
    /// State.
    pub state: EffectState,
    /// Attempt that recorded the intent.
    pub attempt: AttemptId,
}

impl EffectIntent {
    /// Derive the operation ID from the task and the intended effect, so a
    /// retry on another provider names the same operation.
    pub fn derive_op(task: TaskId, kind: EffectKind, payload_digest: &str) -> OperationId {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(task.to_string().as_bytes());
        h.update([0]);
        h.update(kind.tag().as_bytes());
        h.update([0]);
        h.update(payload_digest.as_bytes());
        let d = h.finalize();
        let mut b = [0u8; 16];
        b.copy_from_slice(&d[..16]);
        OperationId::from_uuid(uuid::Builder::from_custom_bytes(b).into_uuid())
    }
}

#[cfg(test)]
mod record_tests {
    use super::*;

    #[test]
    fn recovery_transitions_are_forward_only() {
        use RecoveryState::*;
        let wait = Waiting {
            wake_at: None,
            reason: RecoveryWait::Capacity,
        };
        let review = NeedsReview { reason: "x".into() };
        assert!(Draining.can_advance_to(&Checkpointed));
        assert!(Checkpointed.can_advance_to(&Reserved));
        assert!(Checkpointed.can_advance_to(&wait));
        assert!(wait.can_advance_to(&Reserved));
        assert!(Reserved.can_advance_to(&Restoring));
        assert!(Restoring.can_advance_to(&Done));
        assert!(Restoring.can_advance_to(&review));
        assert!(review.can_advance_to(&Done));
        assert!(review.can_advance_to(&Checkpointed));
        assert!(!review.can_advance_to(&review.clone()));
        assert!(!Draining.can_advance_to(&Reserved));
        assert!(!Restoring.can_advance_to(&Reserved));
        assert!(!Reserved.can_advance_to(&Checkpointed));
        assert!(!wait.can_advance_to(&wait.clone()));
        assert!(!Done.can_advance_to(&Draining));
        assert!(!Done.can_advance_to(&review));
        assert!(Done.is_terminal() && !wait.is_terminal());
    }

    #[test]
    fn derived_op_ignores_attempt_and_is_stable() {
        let t = TaskId::new();
        let a = EffectIntent::derive_op(t, EffectKind::Shell, "d1");
        assert_eq!(a, EffectIntent::derive_op(t, EffectKind::Shell, "d1"));
        assert_ne!(a, EffectIntent::derive_op(t, EffectKind::Shell, "d2"));
        assert_ne!(a, EffectIntent::derive_op(t, EffectKind::Publish, "d1"));
    }
}

#[cfg(test)]
mod op_pin_tests {
    use super::*;

    #[test]
    fn derived_operation_id_is_pinned() {
        let task: TaskId = "task-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e6f".parse().unwrap();
        let op = EffectIntent::derive_op(task, EffectKind::Publish, "digest-1");
        assert_eq!(op.to_string(), "op-97b80c76-13f0-8ddc-bf1d-6ec6ed7f2e44");
    }
}
