//! Durable peer/operator messages (spec 6.6).
//!
//! Delivery is at-least-once with deduplication on [`IdempotencyKey`].
//! Transport acceptance (`Pending`), model handoff (`Delivered`) and explicit
//! consumption (`Acked`) are separate states.

use serde::{Deserialize, Serialize};

use crate::domain::provider::Actor;
use crate::domain::state::StateMachine;
use crate::ids::{CorrelationId, IdempotencyKey, MessageId, RunId, TaskId, WorkerId};
use crate::timestamp::Timestamp;

/// Maximum message body size in bytes (backpressure bound for adapters).
pub const MAX_MESSAGE_BODY_BYTES: usize = 64 * 1024;

/// Durable delivery state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageState {
    /// Stored; not yet handed to the recipient.
    Pending,
    /// Handed off (native ack or returned by `check_messages`); not yet consumed.
    Delivered,
    /// Explicitly consumed by the recipient.
    Acked,
    /// Delivery failed permanently (bounded retries exhausted, recipient gone).
    Failed,
}

impl StateMachine for MessageState {
    const ENTITY: &'static str = "message";

    fn can_transition_to(&self, next: &Self) -> bool {
        use MessageState::*;
        matches!(
            (self, next),
            (Pending, Delivered | Failed)
                // Redelivery after bounded backoff or restart without ack.
                | (Delivered, Acked | Pending | Failed)
                // Operator-requested retry.
                | (Failed, Pending)
        )
    }

    fn is_terminal(&self) -> bool {
        matches!(self, MessageState::Acked)
    }
}

/// Message kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MessageKind {
    /// Direct peer message.
    Direct,
    /// Question expecting an answer (same correlation ID).
    Question,
    /// Answer to a question.
    Answer,
    /// Operator instruction (`swarmctl message`).
    Operator,
    /// Daemon notification (wake-up, task assignment, cancellation notice).
    System,
}

/// A durable message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// ID.
    pub id: MessageId,
    /// Owning run.
    pub run_id: RunId,
    /// Per-recipient monotonically increasing sequence (assigned by the store).
    pub sequence: u64,
    /// Authenticated sender (resolved by the daemon, never self-declared).
    pub sender: Actor,
    /// Recipient worker.
    pub recipient: WorkerId,
    /// Related task.
    pub task_id: Option<TaskId>,
    /// Correlation chain.
    pub correlation_id: Option<CorrelationId>,
    /// Deduplication key.
    pub idempotency_key: IdempotencyKey,
    /// Kind.
    pub kind: MessageKind,
    /// Body (untrusted data, never authorization; ≤ [`MAX_MESSAGE_BODY_BYTES`]).
    pub body: String,
    /// Delivery state.
    pub state: MessageState,
    /// Delivery attempts so far.
    pub attempts: u32,
    /// Creation time.
    pub created_at: Timestamp,
    /// When handed off.
    pub delivered_at: Option<Timestamp>,
    /// When consumed.
    pub acked_at: Option<Timestamp>,
}

/// Input for enqueuing a message; the store assigns ID, sequence and timestamps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewMessage {
    /// Owning run.
    pub run_id: RunId,
    /// Authenticated sender.
    pub sender: Actor,
    /// Recipient.
    pub recipient: WorkerId,
    /// Related task.
    pub task_id: Option<TaskId>,
    /// Correlation chain.
    pub correlation_id: Option<CorrelationId>,
    /// Deduplication key; a repeated key returns the existing message.
    pub idempotency_key: IdempotencyKey,
    /// Kind.
    pub kind: MessageKind,
    /// Body.
    pub body: String,
}

impl NewMessage {
    /// Validate size bounds before storing.
    pub fn validate(&self) -> Result<(), String> {
        if self.body.len() > MAX_MESSAGE_BODY_BYTES {
            return Err(format!(
                "message body is {} bytes; the limit is {MAX_MESSAGE_BODY_BYTES}",
                self.body.len()
            ));
        }
        if self.idempotency_key.0.is_empty() {
            return Err("idempotency key must not be empty".to_owned());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use MessageState::*;

    #[test]
    fn delivery_states() {
        assert!(Pending.can_transition_to(&Delivered));
        assert!(Delivered.can_transition_to(&Acked));
        assert!(Delivered.can_transition_to(&Pending));
        assert!(
            !Pending.can_transition_to(&Acked),
            "must be delivered before ack"
        );
        assert!(!Acked.can_transition_to(&Pending));
        assert!(Acked.is_terminal());
    }

    #[test]
    fn body_size_is_bounded() {
        let mut m = NewMessage {
            run_id: RunId::new(),
            sender: Actor::Operator,
            recipient: WorkerId::new(),
            task_id: None,
            correlation_id: None,
            idempotency_key: IdempotencyKey("k1".into()),
            kind: MessageKind::Operator,
            body: "hi".into(),
        };
        assert!(m.validate().is_ok());
        m.body = "x".repeat(MAX_MESSAGE_BODY_BYTES + 1);
        assert!(m.validate().is_err());
    }
}

/// Maximum size of a knowledge value in bytes.
pub const MAX_KNOWLEDGE_VALUE_BYTES: usize = 32 * 1024;

/// Run-scoped shared knowledge (`publish_knowledge` / `read_knowledge`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnowledgeEntry {
    /// Run.
    pub run_id: RunId,
    /// Key.
    pub key: String,
    /// Value (untrusted data; ≤ [`MAX_KNOWLEDGE_VALUE_BYTES`]).
    pub value: String,
    /// Authenticated author (provenance).
    pub author: Actor,
    /// Last update.
    pub updated_at: Timestamp,
}
