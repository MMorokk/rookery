//! Append-only event publishing and Server-Sent Events (SSE) streaming.
//!
//! Every emitted event is first persisted to SQLite (assigning a strictly
//! increasing `sequence`) and then broadcast to live SSE subscribers.
//! Reconnecting clients pass `Last-Event-ID` to replay missed events cleanly
//! without gaps or duplicates.

use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    http::HeaderMap,
    response::sse::{Event as SseEvent, KeepAlive, Sse},
};
use futures::stream::{self, Stream};
use rookery_core::{
    domain::{
        event::{Event, EventKind, NewEvent},
        provider::Actor,
    },
    ids::{RunId, WorkerId},
    traits::{store::Store, Clock},
};
use tokio::sync::broadcast;

use crate::error::ServerError;

/// Capacity of the live in-memory event broadcast buffer.
const BROADCAST_CAPACITY: usize = 1024;
/// Batch size when replaying historical events on SSE reconnect.
const REPLAY_BATCH: u32 = 500;

/// Event bus backed by [`Store`] + [`broadcast::Sender`].
pub struct EventBus {
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
    tx: broadcast::Sender<Event>,
}

impl EventBus {
    pub fn new(store: Arc<dyn Store>, clock: Arc<dyn Clock>) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self { store, clock, tx }
    }

    /// Persist an event in SQLite and broadcast it to live SSE listeners.
    pub async fn emit(
        &self,
        run_id: Option<RunId>,
        actor: Actor,
        kind: EventKind,
    ) -> Result<Event, ServerError> {
        let event = self
            .store
            .append_event(&NewEvent {
                run_id,
                at: self.clock.now(),
                actor,
                kind,
            })
            .await?;
        let _ = self.tx.send(event.clone());
        Ok(event)
    }

    /// Subscribe to live events.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.tx.subscribe()
    }

    /// Parse an optional `Last-Event-ID` header into a sequence cursor.
    pub fn parse_last_event_id(headers: &HeaderMap) -> u64 {
        headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0)
    }

    /// Build an SSE response streaming events after `last_event_id`, optionally
    /// filtered to `run_id` and/or `agent_id`. Closes cleanly when `shutdown` fires.
    pub async fn sse_stream(
        self: &Arc<Self>,
        last_event_id: u64,
        run_id: Option<RunId>,
        agent_id: Option<WorkerId>,
        shutdown: broadcast::Receiver<()>,
    ) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>> + Send + 'static>, ServerError>
    {
        // A broadcast is only a wakeup. Store transactions also append events
        // directly, and concurrent publishers can broadcast out of sequence.
        let rx = self.subscribe();
        let first = self
            .store
            .read_events(last_event_id, run_id, REPLAY_BATCH)
            .await?;
        let stream = stream::unfold(
            SseState {
                more: first.len() == REPLAY_BATCH as usize,
                backlog: first.into_iter(),
                rx,
                shutdown,
                bus: Arc::clone(self),
                last_seq: last_event_id,
                run_id,
                agent_id,
            },
            |mut state| async move {
                loop {
                    for ev in state.backlog.by_ref() {
                        state.last_seq = ev.sequence;
                        if event_matches_agent(&ev, state.agent_id) {
                            if let Some(frame) = encode_sse(&ev) {
                                return Some((Ok(frame), state));
                            }
                        }
                    }
                    if !state.more {
                        tokio::select! {
                            biased;
                            _ = state.shutdown.recv() => return None,
                            msg = state.rx.recv() => {
                                match msg {
                                    Err(broadcast::error::RecvError::Closed) => return None,
                                    Ok(ev) if ev.sequence <= state.last_seq => continue,
                                    _ => {}
                                }
                            },
                            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                        }
                    }
                    // Dropping the stream on a read error lets EventSource
                    // reconnect with the last sequence it actually received.
                    let page = state
                        .bus
                        .store
                        .read_events(state.last_seq, state.run_id, REPLAY_BATCH)
                        .await
                        .ok()?;
                    state.more = page.len() == REPLAY_BATCH as usize;
                    state.backlog = page.into_iter();
                }
            },
        );

        Ok(Sse::new(stream).keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keep-alive"),
        ))
    }
}

struct SseState {
    more: bool,
    backlog: std::vec::IntoIter<Event>,
    rx: broadcast::Receiver<Event>,
    shutdown: broadcast::Receiver<()>,
    bus: Arc<EventBus>,
    last_seq: u64,
    run_id: Option<RunId>,
    agent_id: Option<WorkerId>,
}

fn encode_sse(ev: &Event) -> Option<SseEvent> {
    let data = serde_json::to_string(ev).ok()?;
    Some(SseEvent::default().id(ev.sequence.to_string()).data(data))
}

/// Returns true if `ev` pertains to `agent_id` (or if no agent filter is set).
pub fn event_matches_agent(ev: &Event, agent_id: Option<WorkerId>) -> bool {
    let Some(target) = agent_id else {
        return true;
    };
    if matches!(&ev.actor, Actor::Worker(w) if *w == target) {
        return true;
    }
    match &ev.kind {
        EventKind::WorkerSpawned { worker_id, .. }
        | EventKind::WorkerStateChanged { worker_id, .. }
        | EventKind::WorkerOutput { worker_id, .. } => *worker_id == target,
        EventKind::MessageQueued {
            sender, recipient, ..
        } => *recipient == target || matches!(sender, Actor::Worker(w) if *w == target),
        _ => false,
    }
}
