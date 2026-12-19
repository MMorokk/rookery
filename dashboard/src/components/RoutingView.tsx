import { useEffect, useState, type FormEvent } from "react";
import { ApiClientError, type OperatorApiClient } from "../api/client";
import { formatMoney, formatReservationKind, formatTimestamp, shortId } from "../api/format";
import type { RoutingExplanation, RunUsage, SimulateRoutingResponse, Task } from "../api/types";
import { SafeText } from "./SafeText";
import { StatusBadge } from "./StatusBadge";

export interface RoutingViewProps {
  client: OperatorApiClient;
  runId: string | null;
  project: string;
  team: string;
  tasks: Task[];
  selectedTaskId: string | null;
  usage: RunUsage | null;
  onSelectTask: (taskId: string) => void;
}

export function RoutingView({
  client,
  runId,
  project,
  team,
  tasks,
  selectedTaskId,
  usage,
  onSelectTask,
}: RoutingViewProps) {
  const effectiveTaskId = selectedTaskId ?? tasks[0]?.id ?? null;
  const [explanation, setExplanation] = useState<RoutingExplanation | null>(null);
  const [loadingExplain, setLoadingExplain] = useState(false);
  const [explainError, setExplainError] = useState<string | null>(null);

  // Route simulator state (zero inference)
  const [simProject, setSimProject] = useState(project || "demo");
  const [simTeam, setSimTeam] = useState(team || "adaptive");
  const [simGoal, setSimGoal] = useState("");
  const [simResult, setSimResult] = useState<SimulateRoutingResponse | null>(null);
  const [simBusy, setSimBusy] = useState(false);
  const [simError, setSimError] = useState<string | null>(null);

  useEffect(() => {
    if (project) setSimProject(project);
    if (team) setSimTeam(team);
  }, [project, team]);

  useEffect(() => {
    if (!runId || !effectiveTaskId) {
      setExplanation(null);
      return;
    }
    let cancelled = false;
    setLoadingExplain(true);
    setExplainError(null);
    client
      .getTaskRouting(runId, effectiveTaskId)
      .then((res) => {
        if (!cancelled) setExplanation(res);
      })
      .catch((err) => {
        if (!cancelled) {
          setExplainError(
            err instanceof ApiClientError ? err.message : "Failed to load routing explanation.",
          );
        }
      })
      .finally(() => {
        if (!cancelled) setLoadingExplain(false);
      });
    return () => {
      cancelled = true;
    };
  }, [client, runId, effectiveTaskId]);

  async function handleSimulate(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (!simGoal.trim()) return;
    setSimBusy(true);
    setSimError(null);
    try {
      const res = await client.simulateRouting({
        project: simProject.trim(),
        team: simTeam.trim(),
        goal: simGoal.trim(),
      });
      setSimResult(res);
    } catch (err) {
      setSimError(err instanceof ApiClientError ? err.message : "Simulation failed.");
    } finally {
      setSimBusy(false);
    }
  }

  // Usage totals grouped strictly by billing mode without fabricating monetary values.
  const usageRecords = usage?.records ?? [];
  const reservations = usage?.reservations ?? [];
  const apiSpendMicros = usageRecords.reduce(
    (sum, r) => (r.billing_mode === "api" && r.spend ? sum + r.spend[0].micros : sum),
    0,
  );
  const totalLocalMs = usageRecords.reduce((sum, r) => sum + (r.local_compute_ms ?? 0), 0);
  const planReviewRecords = usageRecords.filter((r) => r.plan_review).length;

  return (
    <div className="stack-lg">
      <section className="panel" aria-labelledby="routing-explain-heading">
        <div className="panel-header">
          <h2 id="routing-explain-heading">Adaptive Routing Decisions & Escalations</h2>
          {tasks.length > 0 && (
            <label className="inline-field">
              <span className="muted small">Task:</span>
              <select
                value={effectiveTaskId ?? ""}
                onChange={(e) => onSelectTask(e.target.value)}
                aria-label="Select task for routing explanation"
              >
                {tasks.map((t) => (
                  <option key={t.id} value={t.id}>
                    {t.title} ({shortId(t.id, 14)})
                  </option>
                ))}
              </select>
            </label>
          )}
        </div>

        {loadingExplain && <p className="muted">Loading routing explanation...</p>}
        {explainError && (
          <div className="alert alert-danger" role="alert">
            <SafeText text={explainError} />
          </div>
        )}
        {!loadingExplain && !explainError && !explanation && (
          <p className="muted">Select a run with tasks to inspect deterministic route selection.</p>
        )}

        {explanation && (
          <div className="stack">
            {explanation.decisions.length === 0 ? (
              <p className="muted">No route decisions recorded for this task yet.</p>
            ) : (
              explanation.decisions.map((decision, idx) => (
                <article key={`${decision.decided_at}-${idx}`} className="subcard">
                  <div className="meta-row">
                    <StatusBadge
                      value={decision.selected ? "ok" : "warn"}
                      label={decision.selected ? `selected: ${decision.selected}` : "blocked"}
                    />
                    {decision.pinned && <StatusBadge value="info" label="user pin" />}
                    {decision.escalated_from && (
                      <StatusBadge
                        value="warn"
                        label={`escalated from ${decision.escalated_from}`}
                      />
                    )}
                    <span className="muted small">
                      policy <code>{shortId(decision.policy_version, 18)}</code> ·{" "}
                      {formatTimestamp(decision.decided_at)}
                    </span>
                  </div>
                  <p>
                    <SafeText text={decision.reason} />
                  </p>
                  <div className="table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Candidate Route</th>
                          <th>Effective Tier</th>
                          <th>Eligible</th>
                          <th>Estimated Spend</th>
                          <th>Relative Cost</th>
                          <th>Rejected Reason</th>
                        </tr>
                      </thead>
                      <tbody>
                        {decision.candidates.map((c) => (
                          <tr key={c.route}>
                            <td>
                              <code>{c.route}</code>
                            </td>
                            <td>
                              <StatusBadge value={c.tier} />
                            </td>
                            <td>
                              <StatusBadge
                                value={c.eligible ? "ok" : "fail"}
                                label={c.eligible ? "eligible" : "rejected"}
                              />
                            </td>
                            <td>
                              {c.estimated_cost ? (
                                `${formatMoney(c.estimated_cost)} (est.)`
                              ) : (
                                <span className="muted">Unknown</span>
                              )}
                            </td>
                            <td>{c.relative_cost ?? <span className="muted">—</span>}</td>
                            <td className="small">
                              <SafeText text={c.rejected_reason} fallback="—" />
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </article>
              ))
            )}
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="usage-heading">
        <h3 id="usage-heading">Usage & Budget Reservations</h3>
        <p className="muted small">
          Subscription token counts are never converted into synthetic dollar bills. Missing
          provider metrics are displayed as Unknown, and estimates are explicitly labeled.
        </p>

        <div className="kpi-grid">
          <div className="kpi">
            <span className="kpi-label">Usage Records</span>
            <span className="kpi-value">{usageRecords.length}</span>
          </div>
          <div className="kpi">
            <span className="kpi-label">API Spend Recorded</span>
            <span className="kpi-value">
              {apiSpendMicros > 0
                ? formatMoney({ currency: "USD", micros: apiSpendMicros })
                : "USD 0.00"}
            </span>
          </div>
          <div className="kpi">
            <span className="kpi-label">Local Inference</span>
            <span className="kpi-value">
              {totalLocalMs > 0 ? `${(totalLocalMs / 1000).toFixed(1)}s` : "0.0s"}
            </span>
          </div>
          <div className="kpi">
            <span className="kpi-label">Plan-Review Records</span>
            <span className="kpi-value">{planReviewRecords}</span>
          </div>
        </div>

        {usageRecords.length > 0 && (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Route</th>
                  <th>Billing</th>
                  <th>Scope</th>
                  <th>Input / Output Tokens</th>
                  <th>Spend (Provenance)</th>
                  <th>Wall / Local ms</th>
                  <th>Recorded</th>
                </tr>
              </thead>
              <tbody>
                {usageRecords.map((r, idx) => (
                  <tr key={`${r.recorded_at}-${idx}`}>
                    <td>{r.route ?? <span className="muted">—</span>}</td>
                    <td>
                      <StatusBadge value={r.billing_mode} />
                    </td>
                    <td>{r.plan_review ? "plan review" : "execution"}</td>
                    <td>
                      {r.input_tokens ?? "Unknown"} / {r.output_tokens ?? "Unknown"}
                    </td>
                    <td>
                      {r.spend ? (
                        <>
                          {formatMoney(r.spend[0])}{" "}
                          <StatusBadge value={r.spend[1]} label={r.spend[1]} />
                        </>
                      ) : (
                        <span className="muted">
                          {r.billing_mode === "subscription"
                            ? "N/A (subscription)"
                            : r.billing_mode === "local"
                              ? "N/A (local compute)"
                              : "Unknown"}
                        </span>
                      )}
                    </td>
                    <td>
                      {r.wall_ms ?? "—"} / {r.local_compute_ms ?? "—"}
                    </td>
                    <td className="nowrap muted small">{formatTimestamp(r.recorded_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        <h4>Atomic Budget & Slot Reservations ({reservations.length})</h4>
        {reservations.length === 0 ? (
          <p className="muted">No active or historical reservations for this run.</p>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Reservation</th>
                  <th>Kind</th>
                  <th>State</th>
                  <th>Route / Task</th>
                  <th>Updated</th>
                </tr>
              </thead>
              <tbody>
                {reservations.map((r) => (
                  <tr key={r.id}>
                    <td>
                      <code>{shortId(r.id, 18)}</code>
                    </td>
                    <td>{formatReservationKind(r.kind)}</td>
                    <td>
                      <StatusBadge value={r.state} />
                    </td>
                    <td className="small">
                      {r.route ?? "—"} {r.task_id ? `· ${shortId(r.task_id, 14)}` : ""}
                    </td>
                    <td className="nowrap muted small">{formatTimestamp(r.updated_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel" aria-labelledby="sim-heading">
        <h3 id="sim-heading">Routing Simulator (Zero Inference)</h3>
        <form onSubmit={handleSimulate} className="stack">
          <div className="form-row">
            <label className="field">
              <span>Project</span>
              <input
                type="text"
                value={simProject}
                onChange={(e) => setSimProject(e.target.value)}
                required
              />
            </label>
            <label className="field">
              <span>Team preset</span>
              <input
                type="text"
                value={simTeam}
                onChange={(e) => setSimTeam(e.target.value)}
                required
              />
            </label>
          </div>
          <label className="field">
            <span>Goal to classify and route</span>
            <input
              type="text"
              value={simGoal}
              onChange={(e) => setSimGoal(e.target.value)}
              placeholder="e.g. Update README documentation for CLI flags"
            />
          </label>
          <div>
            <button type="submit" className="btn btn-primary" disabled={simBusy || !simGoal.trim()}>
              {simBusy ? "Simulating..." : "Simulate Routing"}
            </button>
          </div>
        </form>

        {simError && (
          <div className="alert alert-danger" role="alert">
            <SafeText text={simError} />
          </div>
        )}

        {simResult && (
          <div className="stack">
            {simResult.results.map((item, idx) => (
              <article key={idx} className="subcard">
                <div className="meta-row">
                  <strong className="strong">
                    <SafeText text={item.task} />
                  </strong>
                  <StatusBadge value={item.complexity} />
                  <StatusBadge value={item.risk} />
                  <StatusBadge
                    value={item.selected ? "ok" : "warn"}
                    label={item.selected ? `selected: ${item.selected}` : "no eligible route"}
                  />
                </div>
                <p className="small">
                  <SafeText text={item.reason} />
                </p>
              </article>
            ))}
          </div>
        )}
      </section>
    </div>
  );
}
