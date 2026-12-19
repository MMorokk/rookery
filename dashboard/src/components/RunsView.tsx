import { useState, type FormEvent } from "react";
import { ApiClientError, newIdempotencyKey, type OperatorApiClient } from "../api/client";
import { formatTaskState, formatTimestamp, shortId } from "../api/format";
import type { CleanupResponse, MessageAccepted, RunStatus } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface RunsViewProps {
  client: OperatorApiClient;
  runStatus: RunStatus | null;
  loading: boolean;
  onRefresh: () => void;
  onInspectTaskRouting: (taskId: string) => void;
  onInspectWorkerLogs: (workerId: string) => void;
  onOpenPlan: (planId: string) => void;
}

export function RunsView({
  client,
  runStatus,
  loading,
  onRefresh,
  onInspectTaskRouting,
  onInspectWorkerLogs,
  onOpenPlan,
}: RunsViewProps) {
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [confirmHardStop, setConfirmHardStop] = useState(false);
  const [feedback, setFeedback] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [cleanupResult, setCleanupResult] = useState<CleanupResponse | null>(null);

  // Quick operator message state
  const [targetWorkerId, setTargetWorkerId] = useState<string>("");
  const [messageBody, setMessageBody] = useState("");
  const [correlationId, setCorrelationId] = useState("");
  const [messageResult, setMessageResult] = useState<MessageAccepted | null>(null);

  if (loading && !runStatus) {
    return (
      <section className="panel">
        <p className="muted">Loading run status...</p>
      </section>
    );
  }

  if (!runStatus) {
    return (
      <section className="panel">
        <h2>No run selected</h2>
        <p className="muted">
          Select a run from the sidebar or start one with <code>rookery run</code>.
        </p>
      </section>
    );
  }

  const { run, tasks, workers, pending_approvals, open_questions } = runStatus;
  const effectiveWorkerId = targetWorkerId || workers[0]?.id || "";
  const isTerminal =
    run.state === "completed" || run.state === "failed" || run.state === "canceled";

  async function executeControl(
    label: string,
    fn: () => Promise<{ message?: string; cleanup?: CleanupResponse }>,
  ) {
    setBusyAction(label);
    setError(null);
    setFeedback(null);
    setConfirmHardStop(false);
    try {
      const res = await fn();
      if (res.message) setFeedback(res.message);
      if (res.cleanup) setCleanupResult(res.cleanup);
      onRefresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : `Failed to ${label} run.`);
    } finally {
      setBusyAction(null);
    }
  }

  async function handleSendMessage(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const trimmed = messageBody.trim();
    if (!effectiveWorkerId || !trimmed) return;
    setBusyAction("message");
    setError(null);
    setMessageResult(null);
    try {
      const accepted = await client.sendOperatorMessage(run.id, effectiveWorkerId, {
        body: trimmed,
        correlation_id: correlationId.trim() || null,
        idempotency_key: newIdempotencyKey("web-msg"),
      });
      setMessageResult(accepted);
      setMessageBody("");
      setCorrelationId("");
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to send message.");
    } finally {
      setBusyAction(null);
    }
  }

  return (
    <div className="stack-lg">
      <section className="panel" aria-labelledby="run-overview-heading">
        <div className="panel-header">
          <div>
            <h2 id="run-overview-heading">
              Run <code>{shortId(run.id, 22)}</code>
            </h2>
            <div className="meta-row">
              <StatusBadge value={run.state} />
              <StatusBadge value={run.mode} />
              <span className="muted">
                project <strong>{run.project}</strong>
              </span>
              <span className="muted">
                team <strong>{run.team}</strong>
              </span>
              <span className="muted">plan review: {run.plan_review}</span>
              {run.base_commit && (
                <span className="muted">
                  base <code>{run.base_commit.slice(0, 12)}</code>
                </span>
              )}
              {run.scope && (
                <span className="muted">
                  scope <code>{shortId(run.scope.scope_id, 16)}</code> rev {run.scope.revision}
                </span>
              )}
            </div>
          </div>

          <div className="action-bar">
            {run.plan_id && (
              <button type="button" className="btn" onClick={() => onOpenPlan(run.plan_id!)}>
                Open Plan
              </button>
            )}
            <button
              type="button"
              className="btn"
              disabled={busyAction !== null || run.state !== "running"}
              onClick={() =>
                executeControl("pause", async () => {
                  const r = await client.pauseRun(run.id);
                  return { message: r.message };
                })
              }
            >
              Pause
            </button>
            <button
              type="button"
              className="btn btn-primary"
              disabled={
                busyAction !== null || (run.state !== "paused" && run.state !== "interrupted")
              }
              onClick={() =>
                executeControl("resume", async () => {
                  const r = await client.resumeRun(run.id);
                  return { message: r.message };
                })
              }
            >
              Resume
            </button>
            <button
              type="button"
              className="btn"
              disabled={busyAction !== null || isTerminal}
              onClick={() =>
                executeControl("checkpoint", async () => {
                  const r = await client.stopRun(run.id, "checkpoint");
                  return { message: r.message };
                })
              }
            >
              Stop (Checkpoint)
            </button>
            {!confirmHardStop ? (
              <button
                type="button"
                className="btn btn-danger"
                disabled={busyAction !== null || isTerminal}
                onClick={() => setConfirmHardStop(true)}
              >
                Stop Workers
              </button>
            ) : (
              <span className="confirm-group">
                <button
                  type="button"
                  className="btn btn-danger"
                  disabled={busyAction !== null}
                  onClick={() =>
                    executeControl("stop_workers", async () => {
                      const r = await client.stopRun(run.id, "stop_workers");
                      return { message: r.message };
                    })
                  }
                >
                  Confirm Terminate Workers
                </button>
                <button type="button" className="btn" onClick={() => setConfirmHardStop(false)}>
                  Cancel
                </button>
              </span>
            )}
            <button
              type="button"
              className="btn"
              disabled={busyAction !== null || !isTerminal}
              onClick={() =>
                executeControl("cleanup", async () => {
                  const c = await client.cleanupRun(run.id);
                  return {
                    cleanup: c,
                    message: `Cleanup removed ${c.removed} workspace(s), refused ${c.refused}.`,
                  };
                })
              }
            >
              Cleanup
            </button>
          </div>
        </div>

        <div className="goal-box">
          <div className="label">Submitted Goal (untrusted plain text)</div>
          <SafeText text={run.goal} as="pre" className="safe-pre" fallback="(plan-driven run)" />
        </div>

        <div className="kpi-grid">
          <div className="kpi">
            <span className="kpi-label">Workers</span>
            <span className="kpi-value">{workers.length}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">Tasks</span>
            <span className="kpi-value">{tasks.length}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">Pending Approvals</span>
            <span className="kpi-value">{pending_approvals.length}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">Open Questions</span>
            <span className="kpi-value">{open_questions.length}</span>
          </div>
        </div>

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
        {cleanupResult && cleanupResult.preserved_patches.length > 0 && (
          <div className="alert alert-warn">
            <strong>Preserved patches:</strong>{" "}
            <SafeText text={cleanupResult.preserved_patches.join(", ")} />
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="workers-heading">
        <h3 id="workers-heading">Workers & Observed Identities ({workers.length})</h3>
        {workers.length === 0 ? (
          <p className="muted">No workers spawned for this run yet.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Worker</th>
                  <th>Role</th>
                  <th>Profile / Route</th>
                  <th>Provider / Harness</th>
                  <th>Observed Identity</th>
                  <th>Workspace / Restarts</th>
                  <th>State</th>
                  <th>Last Activity</th>
                  <th>Actions</th>
                </tr>
              </thead>
              <tbody>
                {workers.map((w) => (
                  <tr key={w.id}>
                    <td>
                      <code>{shortId(w.id, 18)}</code>
                    </td>
                    <td>
                      <div>{w.role}</div>
                      <span className="muted small">{w.role_kind}</span>
                    </td>
                    <td>
                      <div>{w.profile}</div>
                      <span className="muted small">{w.route ?? "unbound route"}</span>
                    </td>
                    <td>
                      <div>{w.provider}</div>
                      <span className="muted small">{w.harness}</span>
                    </td>
                    <td>
                      {w.observed_identity ? (
                        <div>
                          <div>
                            <SafeText
                              text={w.observed_identity.account_label}
                              fallback="unlabeled account"
                            />
                          </div>
                          <div className="muted small">
                            <SafeText text={w.observed_identity.model} fallback="model unknown" /> ·{" "}
                            {w.observed_identity.billing_mode ?? "billing unknown"}
                          </div>
                        </div>
                      ) : (
                        <span className="muted">not yet observed</span>
                      )}
                    </td>
                    <td>
                      <div>
                        <code>{shortId(w.workspace, 14)}</code>
                      </div>
                      <span className="muted small">restarts: {w.restarts}</span>
                    </td>
                    <td>
                      <StatusBadge value={w.state} />
                    </td>
                    <td className="nowrap muted small">{formatTimestamp(w.last_activity)}</td>
                    <td className="nowrap">
                      <button
                        type="button"
                        className="btn btn-sm"
                        onClick={() => onInspectWorkerLogs(w.id)}
                      >
                        Logs
                      </button>{" "}
                      <button
                        type="button"
                        className="btn btn-sm"
                        onClick={() => setTargetWorkerId(w.id)}
                      >
                        Message
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="tasks-heading">
        <h3 id="tasks-heading">Tasks ({tasks.length})</h3>
        {tasks.length === 0 ? (
          <p className="muted">No tasks scheduled yet.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Task</th>
                  <th>Complexity / Risk</th>
                  <th>State</th>
                  <th>Assigned Worker</th>
                  <th>Selected Route</th>
                  <th>Attempts / Escalations</th>
                  <th>Routing</th>
                </tr>
              </thead>
              <tbody>
                {tasks.map((t) => (
                  <tr key={t.id}>
                    <td>
                      <div className="strong">
                        <SafeText text={t.title} />
                      </div>
                      <div className="muted small">
                        <code>{shortId(t.id, 18)}</code>
                        {t.plan_task ? ` · plan:${t.plan_task}` : ""}
                      </div>
                    </td>
                    <td>
                      <StatusBadge value={t.complexity} /> <StatusBadge value={t.risk} />
                    </td>
                    <td>
                      <StatusBadge value={t.state.state} label={formatTaskState(t.state)} />
                    </td>
                    <td>
                      <code>{shortId(t.assigned_worker, 18)}</code>
                    </td>
                    <td>{t.route ?? <span className="muted">pending</span>}</td>
                    <td>
                      {t.attempts} / {t.escalations}
                    </td>
                    <td>
                      <button
                        type="button"
                        className="btn btn-sm"
                        onClick={() => onInspectTaskRouting(t.id)}
                      >
                        Explain
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="quick-msg-heading">
        <h3 id="quick-msg-heading">Send Operator Message</h3>
        {workers.length === 0 ? (
          <p className="muted">No active workers to message in this run.</p>
        ) : (
          <form onSubmit={handleSendMessage} className="stack">
            <div className="form-row">
              <label className="field">
                <span>Recipient worker</span>
                <select
                  value={effectiveWorkerId}
                  onChange={(e) => setTargetWorkerId(e.target.value)}
                >
                  {workers.map((w) => (
                    <option key={w.id} value={w.id}>
                      {w.role} ({w.profile}) — {shortId(w.id, 18)}
                    </option>
                  ))}
                </select>
              </label>
              <label className="field">
                <span>Correlation ID (optional)</span>
                <input
                  type="text"
                  value={correlationId}
                  onChange={(e) => setCorrelationId(e.target.value)}
                  placeholder="corr-..."
                />
              </label>
            </div>
            <label className="field">
              <span>Instruction (stored durably; delivered as untrusted peer/operator data)</span>
              <textarea
                rows={2}
                value={messageBody}
                onChange={(e) => setMessageBody(e.target.value)}
                placeholder="Write a message to the selected worker..."
              />
            </label>
            <div className="action-bar">
              <button
                type="submit"
                className="btn btn-primary"
                disabled={busyAction !== null || !messageBody.trim()}
              >
                {busyAction === "message" ? "Queuing..." : "Send Message"}
              </button>
              {messageResult && (
                <span className="muted small" role="status">
                  Accepted <code>{shortId(messageResult.message_id, 18)}</code> · state:{" "}
                  <StatusBadge value={messageResult.state} />
                </span>
              )}
            </div>
          </form>
        )}
      </section>
    </div>
  );
}
