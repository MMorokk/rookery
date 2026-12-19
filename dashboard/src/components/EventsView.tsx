import { useMemo, useState, type FormEvent } from "react";
import { ApiClientError, newIdempotencyKey, type OperatorApiClient } from "../api/client";
import { formatActor, formatTimestamp, shortId, summarizeEventKind } from "../api/format";
import type { SseConnectionState } from "../api/sse";
import type { EventRecord, MessageAccepted, Worker } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

type EventCategory = "all" | "messages" | "output" | "routing" | "planning" | "diagnostics";

function matchesCategory(ev: EventRecord, category: EventCategory): boolean {
  if (category === "all") return true;
  const t = ev.kind.type;
  switch (category) {
    case "messages":
      return t === "message_queued" || t === "message_state_changed";
    case "output":
      return t === "worker_output";
    case "routing":
      return t === "route_selected" || t === "route_escalated" || t === "reservation_changed";
    case "planning":
      return (
        t === "plan_revision_created" ||
        t === "plan_state_changed" ||
        t === "review_finding_recorded" ||
        t === "clarification_requested" ||
        t === "clarification_answered" ||
        t === "approval_requested" ||
        t === "approval_resolved"
      );
    case "diagnostics":
      return t === "diagnostic" || t === "policy_denied";
  }
}

function eventMentionsWorker(ev: EventRecord, workerId: string): boolean {
  if (ev.actor.type === "worker" && ev.actor.id === workerId) return true;
  const kind = ev.kind as Record<string, unknown>;
  if (kind.worker_id === workerId) return true;
  if (kind.recipient === workerId) return true;
  if (
    kind.sender &&
    typeof kind.sender === "object" &&
    (kind.sender as { id?: string }).id === workerId
  ) {
    return true;
  }
  return false;
}

export interface EventsViewProps {
  client: OperatorApiClient;
  runId: string | null;
  workers: Worker[];
  events: EventRecord[];
  sseState: SseConnectionState;
  lastEventId: number | null;
  workerFilter: string;
  onWorkerFilterChange: (workerId: string) => void;
  onReconnectSse: () => void;
}

export function EventsView({
  client,
  runId,
  workers,
  events,
  sseState,
  lastEventId,
  workerFilter,
  onWorkerFilterChange,
  onReconnectSse,
}: EventsViewProps) {
  const [category, setCategory] = useState<EventCategory>("all");
  const [search, setSearch] = useState("");
  const [composerWorker, setComposerWorker] = useState("");
  const [composerBody, setComposerBody] = useState("");
  const [sending, setSending] = useState(false);
  const [sendError, setSendError] = useState<string | null>(null);
  const [sentResult, setSentResult] = useState<MessageAccepted | null>(null);

  const effectiveWorker = composerWorker || workerFilter || workers[0]?.id || "";

  const filteredEvents = useMemo(() => {
    const query = search.trim().toLowerCase();
    return events.filter((ev) => {
      if (!matchesCategory(ev, category)) return false;
      if (workerFilter && !eventMentionsWorker(ev, workerFilter)) return false;
      if (query) {
        const text =
          `${ev.kind.type} ${summarizeEventKind(ev.kind)} ${formatActor(ev.actor)}`.toLowerCase();
        if (!text.includes(query)) return false;
      }
      return true;
    });
  }, [events, category, workerFilter, search]);

  async function handleSend(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (!runId || !effectiveWorker || !composerBody.trim()) return;
    setSending(true);
    setSendError(null);
    setSentResult(null);
    try {
      const accepted = await client.sendOperatorMessage(runId, effectiveWorker, {
        body: composerBody.trim(),
        idempotency_key: newIdempotencyKey("web-events"),
      });
      setSentResult(accepted);
      setComposerBody("");
    } catch (err) {
      setSendError(err instanceof ApiClientError ? err.message : "Failed to send message.");
    } finally {
      setSending(false);
    }
  }

  return (
    <div className="stack-lg">
      <section className="panel" aria-labelledby="events-heading">
        <div className="panel-header">
          <div>
            <h2 id="events-heading">Messages & Live Event Stream ({filteredEvents.length})</h2>
            <div className="meta-row muted small">
              <span>
                SSE: <StatusBadge value={sseState} />
              </span>
              <span>cursor: {lastEventId ?? "—"}</span>
              <span>all output rendered strictly as plain text (never HTML)</span>
            </div>
          </div>
          <button type="button" className="btn btn-sm" onClick={onReconnectSse}>
            Reconnect Stream
          </button>
        </div>

        <div className="filter-bar">
          <div className="pill-group" role="group" aria-label="Event category filter">
            {(
              [
                ["all", "All"],
                ["messages", "Messages"],
                ["output", "Worker Output"],
                ["routing", "Routing"],
                ["planning", "Plan & Approvals"],
                ["diagnostics", "Diagnostics"],
              ] as const
            ).map(([key, label]) => (
              <button
                key={key}
                type="button"
                className={`pill ${category === key ? "pill-active" : ""}`}
                onClick={() => setCategory(key)}
              >
                {label}
              </button>
            ))}
          </div>

          <label className="inline-field">
            <span className="muted small">Worker:</span>
            <select
              value={workerFilter}
              onChange={(e) => onWorkerFilterChange(e.target.value)}
              aria-label="Filter events by worker"
            >
              <option value="">all workers</option>
              {workers.map((w) => (
                <option key={w.id} value={w.id}>
                  {w.role} ({shortId(w.id, 14)})
                </option>
              ))}
            </select>
          </label>

          <input
            type="search"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Search events or output..."
            aria-label="Search events"
          />
        </div>

        {filteredEvents.length === 0 ? (
          <p className="muted">No events match the current filter.</p>
        ) : (
          <div className="event-feed" role="log" aria-live="polite">
            {filteredEvents.map((ev) => (
              <div key={ev.sequence} className="event-row">
                <div className="event-meta">
                  <span className="event-seq">#{ev.sequence}</span>
                  <span className="muted small">{formatTimestamp(ev.at)}</span>
                  <StatusBadge value={ev.kind.type} />
                  <span className="muted small">actor: {formatActor(ev.actor)}</span>
                </div>
                <SafeText text={summarizeEventKind(ev.kind)} as="pre" className="event-body" />
              </div>
            ))}
          </div>
        )}
      </section>

      {runId && workers.length > 0 && (
        <section className="panel" aria-labelledby="events-compose-heading">
          <h3 id="events-compose-heading">Message a Worker</h3>
          <form onSubmit={handleSend} className="inline-form">
            <select
              value={effectiveWorker}
              onChange={(e) => setComposerWorker(e.target.value)}
              aria-label="Message recipient"
            >
              {workers.map((w) => (
                <option key={w.id} value={w.id}>
                  {w.role} ({w.profile})
                </option>
              ))}
            </select>
            <input
              type="text"
              value={composerBody}
              onChange={(e) => setComposerBody(e.target.value)}
              placeholder="Send durable operator message..."
              aria-label="Message body"
            />
            <button
              type="submit"
              className="btn btn-primary"
              disabled={sending || !composerBody.trim()}
            >
              Send
            </button>
          </form>
          {sendError && (
            <div className="alert alert-danger" role="alert">
              <SafeText text={sendError} />
            </div>
          )}
          {sentResult && (
            <div className="muted small" role="status">
              Queued <code>{shortId(sentResult.message_id, 18)}</code> (
              <StatusBadge value={sentResult.state} />)
            </div>
          )}
        </section>
      )}
    </div>
  );
}
