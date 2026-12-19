import { useState } from "react";
import { ApiClientError, type OperatorApiClient } from "../api/client";
import { formatActor, formatApprovalSubject, formatTimestamp, shortId } from "../api/format";
import type { Approval, ApprovalDecision, ApprovalState, Task } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface ApprovalsViewProps {
  client: OperatorApiClient;
  approvals: Approval[];
  pendingReviewTasks: Task[];
  baseCommit: string | null;
  stateFilter: ApprovalState | "all";
  onStateFilterChange: (next: ApprovalState | "all") => void;
  onResolved: () => void;
}

export function ApprovalsView({
  client,
  approvals,
  pendingReviewTasks,
  baseCommit,
  stateFilter,
  onStateFilterChange,
  onResolved,
}: ApprovalsViewProps) {
  const [reasons, setReasons] = useState<Record<string, string>>({});
  const [busyId, setBusyId] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function resolve(approvalId: string, decision: ApprovalDecision) {
    setBusyId(approvalId);
    setError(null);
    setFeedback(null);
    try {
      const reason = reasons[approvalId]?.trim() || null;
      const res = await client.resolveApproval(approvalId, { decision, reason });
      setFeedback(`Approval ${shortId(res.approval_id, 18)} resolved as ${res.approval.state}.`);
      setReasons((prev) => ({ ...prev, [approvalId]: "" }));
      onResolved();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to resolve approval.");
    } finally {
      setBusyId(null);
    }
  }

  return (
    <div className="stack-lg">
      <section className="panel" aria-labelledby="approvals-heading">
        <div className="panel-header">
          <h2 id="approvals-heading">Approvals Queue ({approvals.length})</h2>
          <label className="inline-field">
            <span className="muted small">Filter state:</span>
            <select
              value={stateFilter}
              onChange={(e) => onStateFilterChange(e.target.value as ApprovalState | "all")}
              aria-label="Approval state filter"
            >
              <option value="all">all</option>
              <option value="pending">pending</option>
              <option value="granted">granted</option>
              <option value="denied">denied</option>
              <option value="revoked">revoked</option>
              <option value="stale">stale</option>
            </select>
          </label>
        </div>

        <p className="muted small">
          Approvals are bound to exact content digests or provider requests. Only the authenticated
          operator or trusted daemon policy can grant or deny; peer messages never authorize
          actions.
        </p>

        {feedback && (
          <div className="alert alert-ok" role="status">
            <SafeText text={feedback} />
          </div>
        )}
        {error && (
          <div className="alert alert-danger" role="alert">
            <SafeText text={error} />
          </div>
        )}

        {approvals.length === 0 ? (
          <p className="muted">No approvals match the current filter.</p>
        ) : (
          <div className="stack">
            {approvals.map((a) => (
              <article key={a.id} className="subcard" data-testid={`approval-${a.id}`}>
                <div className="panel-header">
                  <div className="meta-row">
                    <StatusBadge value={a.state} />
                    <StatusBadge value={a.subject.kind} />
                    <code>{shortId(a.id, 18)}</code>
                    {a.run_id && (
                      <span className="muted small">
                        run <code>{shortId(a.run_id, 16)}</code>
                      </span>
                    )}
                  </div>
                  <span className="muted small">{formatTimestamp(a.requested_at)}</span>
                </div>

                <div className="strong">
                  <SafeText text={formatApprovalSubject(a.subject)} />
                </div>

                {a.subject.kind === "plan_revision" || a.subject.kind === "scope_revision" ? (
                  <div className="muted small">
                    Bound digest: <code>{a.subject.digest}</code>
                  </div>
                ) : null}

                {a.resolved_by && (
                  <div className="muted small">
                    Resolved by {formatActor(a.resolved_by)} at {formatTimestamp(a.resolved_at)}
                    {a.reason ? (
                      <>
                        {" "}
                        — <SafeText text={a.reason} />
                      </>
                    ) : null}
                  </div>
                )}

                {a.state === "pending" && (
                  <div className="inline-form">
                    <input
                      type="text"
                      value={reasons[a.id] ?? ""}
                      onChange={(e) => setReasons((prev) => ({ ...prev, [a.id]: e.target.value }))}
                      placeholder="Optional note / denial reason..."
                      aria-label={`Reason for ${a.id}`}
                    />
                    <button
                      type="button"
                      className="btn btn-primary"
                      disabled={busyId !== null}
                      onClick={() => resolve(a.id, "grant")}
                    >
                      Grant
                    </button>
                    <button
                      type="button"
                      className="btn btn-danger"
                      disabled={busyId !== null}
                      onClick={() => resolve(a.id, "deny")}
                    >
                      Deny
                    </button>
                  </div>
                )}
              </article>
            ))}
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="review-queue-heading">
        <h3 id="review-queue-heading">
          Code Review Queue ({pendingReviewTasks.length} pending independent review)
        </h3>
        {pendingReviewTasks.length === 0 ? (
          <p className="muted">No tasks currently awaiting independent code review in this run.</p>
        ) : (
          <div className="stack">
            {pendingReviewTasks.map((t) => (
              <article key={t.id} className="subcard">
                <div className="meta-row">
                  <StatusBadge value="pending_review" label="pending review" />
                  <StatusBadge value={t.risk} />
                  <code>{shortId(t.id, 18)}</code>
                  {baseCommit && (
                    <span className="muted small">
                      base SHA <code>{baseCommit.slice(0, 12)}</code>
                    </span>
                  )}
                </div>
                <div className="strong">
                  <SafeText text={t.title} />
                </div>
                <div className="muted small">
                  worker: <code>{shortId(t.assigned_worker, 18)}</code> · route: {t.route ?? "—"}
                </div>
                {t.acceptance.length > 0 && (
                  <ul className="plain-list small">
                    {t.acceptance.map((c, idx) => (
                      <li key={idx}>
                        <SafeText text={c} />
                      </li>
                    ))}
                  </ul>
                )}
              </article>
            ))}
          </div>
        )}
      </section>
    </div>
  );
}
