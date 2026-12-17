//! Durable peer/operator messages (spec 6.6).
//!
//! Delivery is at-least-once. Enqueue deduplicates on
//! `(run_id, sender, idempotency_key)`: keys are scoped to the authenticated
//! sender, so two senders can never collide or suppress each other's messages,
//! and reusing a key for different content is a conflict ([`Message::matches_request`]).
//! A requeued message gets a fresh, higher sequence ([`Message::requeued`]) so
//! a recipient's `after_sequence` cursor never hides a redelivery; recipients
//! deduplicate on [`MessageId`].
//! Transport acceptance (`Pending`), model handoff (`Delivered`) and explicit
//! consumption (`Acked`) are separate states.

use serde::{Deserialize, Serialize};

use crate::domain::provider::Actor;
use crate::domain::state::StateMachine;
use crate::error::InvalidTransition;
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
    /// Operator instruction (`rookery message`).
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
    /// Per-recipient monotonically increasing sequence (assigned by the store;
    /// reassigned to a fresh, higher value on requeue).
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
    /// Deduplication key, scoped to `(run_id, sender)`. Re-enqueueing the same
    /// key with identical content returns the existing message; with different
    /// content it is a conflict.
    pub idempotency_key: IdempotencyKey,
    /// Kind.
    pub kind: MessageKind,
    /// Body.
    pub body: String,
}

impl NewMessage {
    /// The deduplication scope: `(run, sender, key)`.
    pub fn dedup_key(&self) -> (RunId, &Actor, &IdempotencyKey) {
        (self.run_id, &self.sender, &self.idempotency_key)
    }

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

impl Message {
    /// Whether a stored message is the same logical message as `request`
    /// (same dedup scope *and* same recipient, task, correlation, kind and
    /// body). Stores return the existing message when this holds and
    /// `StoreError::Conflict` when the dedup key matches but this is false.
    pub fn matches_request(&self, request: &NewMessage) -> bool {
        self.run_id == request.run_id
            && self.sender == request.sender
            && self.idempotency_key == request.idempotency_key
            && self.recipient == request.recipient
            && self.task_id == request.task_id
            && self.correlation_id == request.correlation_id
            && self.kind == request.kind
            && self.body == request.body
    }

    /// Redelivery: `Delivered → Pending` with a fresh per-recipient sequence
    /// (`next_sequence` must exceed the current one) so cursors pick it up again.
    pub fn requeued(&self, next_sequence: u64) -> Result<Message, InvalidTransition> {
        let state = self.state.transition(MessageState::Pending)?;
        if next_sequence <= self.sequence {
            return Err(InvalidTransition {
                entity: "message sequence",
                from: self.sequence.to_string(),
                to: next_sequence.to_string(),
            });
        }
        Ok(Message {
            state,
            sequence: next_sequence,
            delivered_at: None,
            ..self.clone()
        })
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

    fn stored(req: &NewMessage, seq: u64) -> Message {
        Message {
            id: MessageId::new(),
            run_id: req.run_id,
            sequence: seq,
            sender: req.sender.clone(),
            recipient: req.recipient,
            task_id: req.task_id,
            correlation_id: req.correlation_id,
            idempotency_key: req.idempotency_key.clone(),
            kind: req.kind,
            body: req.body.clone(),
            state: MessageState::Delivered,
            attempts: 1,
            created_at: Timestamp::from_unix_millis(0).unwrap(),
            delivered_at: Timestamp::from_unix_millis(1),
            acked_at: None,
        }
    }

    fn req(sender: Actor) -> NewMessage {
        NewMessage {
            run_id: RunId::new(),
            sender,
            recipient: WorkerId::new(),
            task_id: None,
            correlation_id: None,
            idempotency_key: IdempotencyKey("q1".into()),
            kind: MessageKind::Question,
            body: "which file?".into(),
        }
    }

    #[test]
    fn dedup_is_sender_scoped_and_content_checked() {
        let a = req(Actor::Worker(WorkerId::new()));
        let m = stored(&a, 1);
        assert!(m.matches_request(&a), "identical retry is a duplicate");

        let mut b = a.clone();
        b.sender = Actor::Worker(WorkerId::new());
        assert_ne!(
            a.dedup_key(),
            b.dedup_key(),
            "other sender, same key: no collision"
        );
        assert!(!m.matches_request(&b));

        let mut c = a.clone();
        c.body = "different".into();
        assert_eq!(a.dedup_key(), c.dedup_key());
        assert!(!m.matches_request(&c), "same key, other body: conflict");
        let mut d = a.clone();
        d.recipient = WorkerId::new();
        assert!(
            !m.matches_request(&d),
            "same key, other recipient: conflict"
        );
    }

    #[test]
    fn requeue_moves_message_past_cursor() {
        let m = stored(&req(Actor::Operator), 5);
        let cursor = 5; // recipient already saw sequence 5
        let r = m.requeued(9).unwrap();
        assert_eq!(r.state, MessageState::Pending);
        assert!(
            r.sequence > cursor,
            "redelivery must be visible after the cursor"
        );
        assert_eq!(r.delivered_at, None);
        assert_eq!(r.id, m.id, "same message id for recipient-side dedup");
        assert!(m.requeued(5).is_err(), "sequence must increase");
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
